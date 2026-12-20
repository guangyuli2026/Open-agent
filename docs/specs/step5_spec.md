# Step 5 规格书：Cache-Aware 上下文治理（Offload 落盘切片 + 高水位带冷却前缀缓存友好压缩 + 抗压缩工作状态锚点）

- **状态**：待开发实现（基于已冻结的 [ADR-001](../adr/ADR-001-contract-extensions.md)、[Phase 0 探针实测报告](../phase0_probes.md) 与 [Step 1–Step 4 规格书](./step2_spec.md)）
- **日期**：2026-12-19
- **适用范围**：
  - `src/governance/__init__.py`、`src/governance/offload.py`、`src/governance/compaction.py`（全部新增）
  - `examples/05_context_governance.py`（新增）及全量离线单元测试 `tests/`
- **架构红线**：**零核心修改——禁止修改 `src/core/`、`src/providers/` 与 `pyproject.toml` 下任何文件**；100% 复用 ADR-001 已冻结的 `OffloadStore` / `Middleware` / `TokenCounter` 协议、`OffloadRef` / `SliceResult` / `RunConfig` / `RunSnapshot` / `TurnContext` 数据契约与 `Runner` 既有生命周期钩子。

---

## 1. 核心目标与非目标

### 1.1 核心目标
1. **安全落盘与受控切片检索（`src/governance/offload.py`）**：
   - 实现 `FileOffloadStore`，100% 兼容冻结的 `src.core.protocols.OffloadStore` Protocol，按 `run_id` 隔离原子持久化至 `<base_dir>/<run_id>/offloads/<ref_id>.txt`，严格拦截路径穿越与符号链接逃逸；
   - 使用 `TokenCounter` 精确统计落盘 Token 数，生成受长度上限约束的头尾 `preview`、总行数与字节数的 `OffloadRef`；
   - `read_slice(...)` 通过 `asyncio.to_thread` 卸载大文件磁盘 I/O（绝不阻塞事件循环），支持 1-based 原始行号分页与大小写不敏感关键词过滤，返回真实行号标记、全局 `matched_lines`、`total_lines` 与 `truncated` 标志；
   - 实现 `OffloadMiddleware(BaseMiddleware)`：在 `after_tool` 自动将超过 `ctx.config.offload_token_threshold` 的工具输出落盘并替换为精简摘要（显式跳过 `read_offload_slice` 防止递归卸载），可选发射 `context_offload` Trace 记录 `saved_tokens`；
   - 提供 `create_offload_tools(store)` 生成 `read_offload_slice`（`risk="read_only"`, `idempotency="idempotent"`，运行时从 `ctx.snapshot.run_id` 自动读取 `run_id`，LLM Schema 零暴露，彻底阻断跨 Run 越权读取）。
2. **Cache-Aware 高水位带冷却压缩与抗压缩任务锚点（`src/governance/compaction.py`）**：
   - **真实全量上下文水位计算（审计硬伤 3 必改）**：计算当前轮上下文占用时，必须计入**动态 `system_prompt`（含字符串 / 同步或异步 `InstructionsProvider` / 降级注入的 `output_type` Schema 提示词）+ `agent.tools` 与 `agent.handoffs` 的 OpenAI Schema + `snapshot.messages`**，以与 `Runner._call_model_turn` 100% 一致的口径除以 `ctx.config.max_context_tokens`，再与 `ctx.config.compact_high_watermark_ratio` 对比；
   - **滞回冷却保护**：严格校验 `ctx.snapshot.turn_count - last_compact_turn >= ctx.config.compact_cooldown_turns`（与 `ctx.last_compact_turn`、`ctx.snapshot.last_compact_turn` 双向同步），冷却期内绝不重复压缩，避免频繁破坏上游 Prompt KV Cache；
   - **不可变 System Prefix 与 `tool_call_id` 原子成组保护**：绝不修改 `Agent` 的 System Prompt 前缀（确保跨轮首条 `role="system"` 消息字节级 100% 稳定），且将每条 `assistant(tool_calls=[...])` 与其后全部配对的 `role="tool"` 归为不可拆分的原子单元，完整保留最近 `keep_recent_groups`（默认 `3`）组活跃对话，杜绝孤儿 `tool` 消息或悬空 `tool_calls`；
   - **抗压缩结构化工作状态锚点（审计 P1 补强）**：每次压缩均从 `ctx.snapshot.working_state`（目标、已完成关键里程碑、当前阻塞/约束及任意自定义键）无损生成锚定区块，并与中段折叠摘要合并为单条标记化 `role="user"` 锚定摘要消息；支持可插拔同步/异步 `Summarizer` 回调，默认提供零外部调用的确定性结构化规则摘要器（同时保留既有 Offload `ref_id` 指针与前次摘要脉络）；
   - 实现 `CompactionMiddleware(BaseMiddleware)`（挂载于 `before_model`），压缩成功后双向同步 `last_compact_turn` 并可选发射 `context_compacted` Trace 事件。
3. **离线可复现端到端演示（`examples/05_context_governance.py`）**：
   - 支持 `--offline` 零 API Key 完整演示大输出自动 Offload、`read_offload_slice` 关键词/分页检索、全量水位触发压缩、冷却防抖与不可变 System Prefix 验证。

### 1.2 非目标（严控复杂度）
- **零核心文件修改**：不修改 `src/core/types.py`、`src/core/protocols.py`、`src/core/runner.py`、`src/core/hooks.py`、`src/core/trace.py`、`src/core/exceptions.py` 与 `src/providers/`；不新增第三方依赖。
- **不做外部对象存储或向量检索**：Step 5 仅提供本地文件系统 `FileOffloadStore` 与确定性行/关键词切片检索（第三方可通过实现 `OffloadStore` Protocol 扩展 S3/DB，框架层不引入重型依赖）。
- **不新增内置 LLM 摘要客户端或自动状态抽取模型调用**：`CompactionMiddleware` 通过可插拔 `Summarizer` 回调开放 LLM 摘要扩展能力，默认实现保持 100% 离线确定性与零额外模型计费；`working_state` 由业务工具或上层调用方按需写入 `RunSnapshot.working_state`。
- **不引入持久化 SQLite WAL 清理或 Offload GC 后台守护线程**：Offload 文件按 `<base_dir>/<run_id>/offloads/` 天然目录隔离，运行级目录清理由调用方或 Step 6 统一管理。

---

## 2. 模块清单与改动边界

| 文件路径 | 变更类型 | 核心职责 |
| :--- | :--- | :--- |
| `src/governance/offload.py` | **新增** | `OffloadError`、`OffloadPathError`、`OffloadNotFoundError`、`READ_OFFLOAD_SLICE_TOOL_NAME`、`validate_offload_id`、`FileOffloadStore`、`format_offload_summary`、`OffloadMiddleware`、`create_offload_tools` |
| `src/governance/compaction.py` | **新增** | `ContextTokenEstimate`、`Summarizer`、`estimate_turn_context_tokens`、`group_messages_atomically`、`format_working_state_anchor`、`deterministic_rule_summarizer`、`build_anchored_summary_message`、`CompactionMiddleware` |
| `src/governance/__init__.py` | **新增** | 统一导出 `src/governance` 全部公开异常、常量、类与工厂函数 |
| `examples/05_context_governance.py` | **新增** | 支持 `--offline`（离线脚本化 Provider）与真模型端点的完整上下文治理端到端示例 |
| `tests/test_offload.py`、`tests/test_compaction.py` | **新增测试** | 全量离线单元测试，严格覆盖 AC1–AC6 |

> 全部新增代码须遵循 `from __future__ import annotations`，满足 `mypy src`（strict）与 `ruff check src tests examples`，并沿用项目高信噪比中文注释规范（仅阐述模块架构职责、安全不变量与并发/缓存边界，禁止注水）。

---

## 3. 精确模块设计与类型契约

### 3.1 `src/governance/offload.py`

#### 3.1.1 常量、受控异常与路径防穿越校验

```python
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from src.core.exceptions import AgentRuntimeError
from src.core.hooks import BaseMiddleware
from src.core.protocols import OffloadStore, TokenCounter
from src.core.trace import JsonlTracer
from src.core.types import OffloadRef, SliceResult, ToolCall, ToolSpec, TurnContext
from src.providers.token_counter import TiktokenCounter, create_token_counter

# 切片检索工具固定名称；OffloadMiddleware 默认强制跳过该工具输出以彻底杜绝递归卸载
READ_OFFLOAD_SLICE_TOOL_NAME: str = "read_offload_slice"


class OffloadError(AgentRuntimeError):
    """上下文 Offload 存储、切片检索或路径安全校验受控异常基类。"""


class OffloadPathError(OffloadError):
    """非法的 run_id / ref_id、路径穿越尝试或符号链接逃逸异常。"""


class OffloadNotFoundError(OffloadError):
    """目标 ref_id 在指定 run_id 命名空间下不存在时抛出的异常。"""


def validate_offload_id(value: str, *, kind: str = "id") -> str:
    """校验 run_id 或 ref_id 的路径安全性，合法时原样返回，非法立即抛 OffloadPathError。"""
```

**`validate_offload_id` 强制安全不变量**：
1. 必须为非空 `str`，严格匹配正则 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`（自动拒绝 `/`、`\`、`:`、空格、NUL 字节 `\x00` 与超长名称）。
2. 不得包含 `".."` 子串（无论位于开头、中间还是末尾）。
3. 去除首个 `.` 及其后缀后的大小写不敏感词干不得命中 Windows 设备保留名集合（`CON`、`PRN`、`AUX`、`NUL`、`COM1..COM9`、`LPT1..LPT9`）。
4. 任一条件不满足立即抛出 `OffloadPathError(f"Invalid offload {kind}: {value!r}")`。

#### 3.1.2 `FileOffloadStore`（实现 `src.core.protocols.OffloadStore`）

```python
class FileOffloadStore:
    """基于本地文件系统的 OffloadStore 实现，按 run_id 隔离落盘并提供非阻塞受控切片读取。"""

    def __init__(
        self,
        base_dir: str | Path,
        *,
        token_counter: TokenCounter | None = None,
        preview_head_lines: int = 6,
        preview_tail_lines: int = 4,
        preview_max_chars: int = 800,
        max_slice_limit: int = 500,
        max_slice_chars: int = 16_000,
    ) -> None: ...

    @property
    def base_dir(self) -> Path: ...

    @property
    def token_counter(self) -> TokenCounter: ...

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
```

**精确实现规约**：
1. **构造校验**：
   - `preview_head_lines < 0`、`preview_tail_lines < 0`、`preview_max_chars <= 0`、`max_slice_limit <= 0` 或 `max_slice_chars <= 0` 时立即抛出 `ValueError`。
   - `token_counter` 为 `None` 时默认使用 `TiktokenCounter("o200k_base")`。
2. **存储路径与双重逃逸防御**：
   - 持久化目标路径严格为：`<base_dir>/<run_id>/offloads/<ref_id>.txt`（UTF-8 编码）。
   - 解析目标路径前依次执行：
     1. `validate_offload_id(run_id, kind="run_id")` 与 `validate_offload_id(ref_id, kind="ref_id")`；
     2. 校验 `base_dir`（若存在）、`run_dir`、`offloads_dir` 与目标文件均非符号链接（`is_symlink()` 或 Windows `is_junction()` 为 `True` 即抛 `OffloadPathError`）；
     3. 校验 `target.resolve(strict=False).is_relative_to(offloads_dir.resolve(strict=False))` 且 `offloads_dir.resolve(strict=False).is_relative_to(base_root)`，不满足即抛 `OffloadPathError`。
3. **`put(run_id, tool_call_id, raw_output) -> OffloadRef`**：
   - 在事件循环先校验 `run_id`，生成安全且无碰撞的 `ref_id`：取 `tool_call_id` 中仅保留 `[A-Za-z0-9_-]` 的前 24 字符（为空时回退 `"call"`），拼装 `f"off_{safe_prefix}_{uuid.uuid4().hex[:8]}"`（恒满足 `validate_offload_id`）。
   - 通过 `await asyncio.to_thread(self._put_sync, run_id, tool_call_id, ref_id, raw_output)` 执行磁盘写入、行数统计、预览构建与 Token 计数：
     - **原子落盘**：写入同目录临时文件 `.{ref_id}.tmp`（`encoding="utf-8", newline=""`），`flush()` 后执行 `os.replace(tmp_path, target_path)`，异常时尽力清理 `.tmp`，防止半截文件被并发读到；
     - **精确统计**：`byte_size = len(raw_output.encode("utf-8"))`，`lines = raw_output.splitlines()`，`line_count = len(lines)`，`token_count = self._token_counter.count_text(raw_output)`；
     - **头尾有界预览（`preview`）**：
       - `lines` 为空时返回 `""`；
       - 当 `len(lines) <= preview_head_lines + preview_tail_lines`：拼接全文，若超过 `preview_max_chars` 则按头尾各留约半数字符并在中间插入 `"\n... [truncated] ...\n"`；
       - 当 `len(lines) > preview_head_lines + preview_tail_lines`：取前 `preview_head_lines` 行与后 `preview_tail_lines` 行，中间以 `f"\n... ({omitted} lines omitted) ...\n"` 连接，且对单行超长场景（如压缩单行 JSON）按字符配额截断，严格保证 **`len(preview) <= preview_max_chars`**。
4. **`read_slice(run_id, ref_id, *, offset=1, limit=80, keyword=None) -> SliceResult`**：
   - 在事件循环校验 `run_id`、`ref_id`（非法抛 `OffloadPathError`），以及 `offset >= 1`、`limit >= 1`（非法抛 `ValueError`）。
   - 将有效单页行数夹紧为 `effective_limit = min(limit, self._max_slice_limit)`。
   - 通过 `await asyncio.to_thread(self._read_slice_sync, run_id, ref_id, offset, effective_limit, keyword)` 流式逐行读取目标文件（不存在或非常规文件时抛 `OffloadNotFoundError`），严格规约如下：
     - **统一 1-based 原始文件行号语义**：`offset` 在有无 `keyword` 两种模式下均表示 **1-based 原始文件起始行号**；返回内容中每一行均附带真实行号标记 `f"L{lineno}: {line_text}"`（去除尾部 `\r\n`）。
     - **无过滤模式（`keyword is None or keyword == ""`）**：
       - `matched_lines = None`；
       - 顺序扫描全文件得到精确 `total_lines`，收集 `offset <= lineno < offset + effective_limit` 的行；
       - 按行拼接并强制受 `max_slice_chars` 保护（若下一行会超出 `max_slice_chars` 则提前停止收集并置 `char_truncated = True`；若首行自身超过 `max_slice_chars`，将该行截断至 `max_slice_chars` 并置 `char_truncated = True`）；
       - 若未收集到任何行（空文件或 `offset > total_lines`）：`content = ""`, `start_line = 0`, `end_line = 0`, `truncated = False`；
       - 否则：`start_line = first_real_lineno`, `end_line = last_real_lineno`, `truncated = (end_line < total_lines) or char_truncated`。
     - **关键词过滤模式（`keyword` 为非空字符串）**：
       - 使用 `kw_lower = keyword.lower()` 逐行执行大小写不敏感子串匹配（`kw_lower in line_text.lower()`）；
       - 完整扫描全文件统计精确 `total_lines` 与全文件匹配总数 `matched_lines: int`；
       - 对满足 `lineno >= offset` 的匹配行，按序收集最多 `effective_limit` 行（同样受 `max_slice_chars` 保护），并记录在 `end_line` 之后是否还存在未返回的匹配行 `has_more_matches`；
       - 若无命中行写入本页：`content = ""`, `start_line = 0`, `end_line = 0`, `truncated = False`, `matched_lines = total_matched`；
       - 否则：`start_line = first_real_lineno`, `end_line = last_real_lineno`, `truncated = has_more_matches or char_truncated`, `matched_lines = total_matched`。
     - **翻页统一不变量**：无论是否携带 `keyword`，只要 `result.truncated is True` 且 `result.end_line > 0`，下一页起始行号恒为 `offset = result.end_line + 1`。

#### 3.1.3 `format_offload_summary` 与 `OffloadMiddleware`

```python
def format_offload_summary(ref: OffloadRef, *, tool_name: str) -> str:
    """将 OffloadRef 格式化为注入对话上下文的紧凑指针摘要文本。"""


class OffloadMiddleware(BaseMiddleware):
    """在 after_tool 节点自动将超阈值大工具输出卸载至 OffloadStore 的治理中间件。"""

    name: str = "offload"

    def __init__(
        self,
        store: OffloadStore,
        *,
        token_counter: TokenCounter | None = None,
        token_counter_factory: Callable[[str], TokenCounter] = create_token_counter,
        tracer: JsonlTracer | None = None,
        skip_tool_names: frozenset[str] | set[str] | None = None,
    ) -> None: ...

    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str: ...
```

**精确行为规约**：
1. **防递归保护（不可绕过）**：内部固定 `self._skip_tool_names = frozenset({READ_OFFLOAD_SLICE_TOOL_NAME, *(skip_tool_names or ())})`；`call.name in self._skip_tool_names` 时立即原样返回 `raw_output`，确保 `read_offload_slice` 自身输出永远不会触发二次卸载。
2. **阈值判定**：
   - `threshold = ctx.config.offload_token_threshold`；当 `not raw_output` 或 `threshold <= 0` 时直接原样返回 `raw_output`。
   - 获取模型匹配的 `TokenCounter`（优先使用显式注入的 `token_counter`，否则按 `ctx.agent.model` 惰性缓存 `token_counter_factory(ctx.agent.model)`）。
   - 计算 `raw_tokens = counter.count_text(raw_output)`；当 `raw_tokens <= threshold` 时直接原样返回 `raw_output`（零磁盘写入）。
3. **落盘、紧凑摘要与观测**：
   - 当 `raw_tokens > threshold` 时，调用 `ref = await self._store.put(ctx.snapshot.run_id, call.id, raw_output)`。
   - 生成紧凑摘要 `summary = format_offload_summary(ref, tool_name=call.name)`，内容必须清晰包含：`tool`、`ref_id`、`total_lines`、`byte_size`、`token_count`、`preview` 与显式调用指引 `read_offload_slice(ref_id="...", offset=1, limit=80, keyword=None)`。
   - 计算 `summary_tokens = counter.count_text(summary)` 与 `saved_tokens = max(0, raw_tokens - summary_tokens)`。
   - 若配置了 `self._tracer`，发射 `context_offload` Trace 事件：
     - `run_id=ctx.snapshot.run_id`、`event_type="context_offload"`、`turn_index=ctx.snapshot.turn_count`、`agent=ctx.agent.name`；
     - `data={"tool": call.name, "tool_call_id": call.id, "ref_id": ref.ref_id, "byte_size": ref.byte_size, "line_count": ref.line_count, "raw_tokens": raw_tokens, "summary_tokens": summary_tokens, "saved_tokens": saved_tokens, "threshold": threshold}`。
4. **异常兜底边界**：
   - `asyncio.CancelledError` 与 `OffloadPathError` 必须原样向上传播（绝不吞掉取消或安全异常）。
   - 若 `store.put(...)` 遭遇磁盘基础设施错误（`OSError`），降级为内存有界头尾截断文本（附 `[Offload storage error: ...; output truncated in memory]` 提示，长度受控不撑爆上下文），并在配置 `tracer` 时发射 `context_offload_failed` 事件。

#### 3.1.4 `create_offload_tools`

```python
def create_offload_tools(
    store: OffloadStore,
    *,
    default_limit: int = 80,
    max_limit: int = 200,
) -> list[ToolSpec]:
    """生成面向 LLM 的受控切片检索工具集（含 read_offload_slice），自动绑定当前 run_id。"""
```

**精确工具契约**：
- 构造校验：`default_limit < 1`、`max_limit < 1` 或 `default_limit > max_limit` 时抛出 `ValueError`。
- 返回单元素列表 `[read_offload_slice_spec]`，经 `@function_tool` 构建，属性固定为：
  - `name = "read_offload_slice"`
  - `risk = "read_only"`（允许在 `Runner` 中与其他只读工具真并发）
  - `idempotency = "idempotent"`（支持 Step 6 WAL 安全重试）
  - `strict_json_schema = True`
- 内部处理函数签名：
  ```python
  async def read_offload_slice(
      ctx: TurnContext,
      ref_id: str,
      offset: int = 1,
      limit: int = default_limit,  # 默认 80
      keyword: str | None = None,
  ) -> str: ...
  ```
- **跨 Run 越权隔离不变量**：
  - 首参标注 `ctx: TurnContext`，由 `src/core/tool.py` 自动从 LLM JSON Schema 剥离，**LLM 参数表中绝对不出现 `run_id`**；
  - 执行时强制取 `run_id = ctx.snapshot.run_id` 传入 `store.read_slice(run_id, ref_id, ...)`，因此即使 LLM 伪造或获知其他 Run 的 `ref_id`，也只能在当前 `run_id` 目录下查找并收到 `OffloadNotFoundError`（在 `Runner` 中转化为受控 `"Tool error (read_offload_slice): ..."`）。
- 参数与返回格式化：
  - 若 `offset < 1` 或 `limit < 1`，抛出 `ModelBehaviorError` 指导模型自愈重试；
  - 将 `limit` 夹紧至 `effective_limit = min(limit, max_limit)`；
  - 返回格式清晰呈现元数据头（`ref_id`、`lines=start-end/total`、`truncated`、关键词模式下附 `keyword` 与 `matched_lines`）、带真实行号的正文，以及当 `result.truncated` 为 `True` 且 `result.end_line > 0` 时的下一页调用提示（`offset=result.end_line + 1`）。

---

### 3.2 `src/governance/compaction.py`

#### 3.2.1 类型定义与常量

```python
from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from src.core.hooks import BaseMiddleware
from src.core.protocols import TokenCounter
from src.core.trace import JsonlTracer
from src.core.types import Message, TurnContext
from src.providers.token_counter import create_token_counter

# 标记由 CompactionMiddleware 生成的锚定摘要消息（存放于 Message.metadata）
COMPACTION_SUMMARY_META_KEY: str = "compaction_summary"

# 可插拔摘要器回调契约：接收待折叠消息、只读 working_state 与当前 TurnContext，支持同步或异步返回摘要正文
Summarizer = Callable[
    [Sequence[Message], Mapping[str, Any], TurnContext],
    str | Awaitable[str],
]


@dataclass(frozen=True)
class ContextTokenEstimate:
    """单轮完整上下文 Token 占用明细（与 Runner._call_model_turn 统计口径 100% 对齐）。"""

    total_tokens: int
    messages_tokens: int
    system_prompt: str
    tool_schemas: tuple[dict[str, Any], ...]
```

#### 3.2.2 全量真实上下文水位估算（审计硬伤 3 核心落地点）

```python
async def estimate_turn_context_tokens(
    ctx: TurnContext,
    counter: TokenCounter,
    *,
    include_strict_tool_flag: bool = False,
) -> ContextTokenEstimate:
    """按与 Runner._call_model_turn 完全一致的口径估算当前轮全量上下文 Token。"""
```

**精确计算步骤（必须完整覆盖 4 部分）**：
1. **工具与 Handoff Schema 组装**：
   - 调用 `resolve_handoffs(ctx.agent)` 解析全部 Handoff；
   - 合并 `[to_openai_tool_schema(spec, include_strict=include_strict_tool_flag) for spec in ctx.agent.tools]` 与 `[ho.to_openai_tool_schema(include_strict=include_strict_tool_flag) for ho in resolved_handoffs]` 得到 `tool_schemas`。
2. **动态 `system_prompt` 与 `output_type` 降级指令组装**：
   - 若 `isinstance(ctx.agent.instructions, str)` 直接取该字符串，否则调用 `ctx.agent.instructions(ctx)`（若为 awaitable 则 `await`）；
   - 若 `ctx.agent.output_type is not None`：通过 `build_output_schema(ctx.agent.output_type)` 编译（`CompactionMiddleware` 内部可按 `output_type` 缓存避免重复编译），并在未走原生 `response_format`（即 `not (ctx.config.use_native_response_format and not tool_schemas and output_schema.to_openai_response_format() is not None)`）时，按与 `Runner._call_model_turn` 完全一致的格式将 `output_schema.build_prompt_instruction()` 拼接到临时 `system_prompt` 尾部（绝不回写 `ctx.agent` 或 `ctx.snapshot.messages`）。
3. **临时请求消息拼装**：
   - `request_messages = [Message(role="system", content=system_prompt), *ctx.snapshot.messages]`（当 `system_prompt` 非空时；否则为 `list(ctx.snapshot.messages)`）。
4. **精确计数**：
   - `total_tokens = counter.count_messages(request_messages, tools=tool_schemas or None)`；
   - `messages_tokens = counter.count_messages(ctx.snapshot.messages, tools=None)`；
   - 返回 `ContextTokenEstimate(total_tokens=total_tokens, messages_tokens=messages_tokens, system_prompt=system_prompt, tool_schemas=tuple(tool_schemas))`。

#### 3.2.3 `tool_call_id` 原子成组切分

```python
def group_messages_atomically(messages: Sequence[Message]) -> list[list[Message]]:
    """将非前导 system 会话历史切分为不可拆分的原子消息分组，严禁拆散 assistant(tool_calls) 与其 tool 响应。"""
```

**精确成组不变量**：
1. 顺序扫描输入 `messages`（调用方已先剥离前导不可变 `role="system"` 消息）：
   - 遇到 `msg.role == "assistant"` 且 `msg.tool_calls` 非空：
     - 收集 `expected_ids = {tc.id for tc in msg.tool_calls if tc.id}`；
     - 新建组 `group = [msg]`，连续吸纳其后全部满足 `m.role == "tool" and m.tool_call_id in expected_ids` 的消息（若单条 `assistant` 并发调用多个工具，所有配对 `tool` 响应一并归入该原子组）。
   - 遇到未紧跟在对应 `assistant` 之后的 `msg.role == "tool"`（防御异常/乱序外部历史）：
     - 若此前已存在包含匹配 `tool_call_id` 的 `assistant` 分组（索引 `k`），则将 `groups[k:]` 与当前 `msg` 整体合并为单个原子组，确保切分点绝不横跨配对区间；
     - 否则作为孤立单元归组（压缩阶段若发现保留区首组为孤立 `role="tool"`，将其并入中段折叠，保证保留历史永不以孤儿 `tool` 开头）。
   - 其他消息（`user`、无 `tool_calls` 的 `assistant` 等）各自形成单元素原子组 `[msg]`。
2. **输出严格保证**：对任意切分索引 `split_idx`，`recent = [m for g in groups[split_idx:] for m in g]` 中不存在孤儿 `role="tool"`，也不存在因切分导致的悬空 `tool_calls`。

#### 3.2.4 抗压缩结构化工作状态锚点与默认确定性摘要器

```python
def format_working_state_anchor(working_state: Mapping[str, Any]) -> str:
    """将 RunSnapshot.working_state 渲染为确定性结构化锚点文本（空字典返回空串）。"""


def deterministic_rule_summarizer(
    messages: Sequence[Message],
    working_state: Mapping[str, Any],
    ctx: TurnContext,
    *,
    max_summary_chars: int = 2_400,
) -> str:
    """零外部调用、确定性可复现的结构化规则摘要器，作为 CompactionMiddleware 默认摘要策略。"""


def build_anchored_summary_message(
    summary_body: str,
    *,
    working_state: Mapping[str, Any],
    folded_count: int,
    turn_index: int,
) -> Message:
    """将抗压缩 working_state 锚点与中段历史摘要合并为单条 role='user' 锚定摘要消息。"""
```

**精确生成规则**：
1. **`format_working_state_anchor(working_state)`**：
   - `working_state` 为空返回 `""`；
   - 按固定优先顺序渲染规范锚点字段：`goal`（目标）、`completed_milestones`（已完成关键里程碑）、`current_step`（当前步骤）、`blockers`（当前阻塞）、`constraints`（硬性约束）、`artifacts`（关键产物/指针）；
   - 其余任意自定义字段按字典键字母序（`sorted`）渲染，列表按条目列表输出、字典按 `json.dumps(..., sort_keys=True, ensure_ascii=False)` 输出，确保**任何 `working_state` 键都不会被静默丢弃**。
2. **`deterministic_rule_summarizer(messages, working_state, ctx, *, max_summary_chars=2_400)`**：
   - 零网络调用、100% 确定性：
   - 若某条消息带有 `msg.metadata.get(COMPACTION_SUMMARY_META_KEY) is True`（前次压缩生成的锚定摘要），仅提取其 `## Folded History Summary` 正文承接（避免多次压缩产生嵌套重复头与重复锚点）；
   - 对 `user` / 普通 `assistant` 消息提取单行精简摘录；
   - 对带 `tool_calls` 的 `assistant` 记录调用的工具名与精简参数摘要；
   - 对 `tool` 消息记录 `- [tool:<name>] <excerpt>`，**若内容包含 `ref_id: <off_...>` 指针则优先显式保留该 `ref_id`**，确保已卸载产物在压缩后仍可继续经 `read_offload_slice` 检索；
   - 总字符数严格收敛于 `max_summary_chars` 内（超出时保留近期折叠要点并标注截断计数）。
3. **`build_anchored_summary_message(...)`**：
   - 返回 `Message(role="user", content=..., metadata={COMPACTION_SUMMARY_META_KEY: True, "compacted_at_turn": turn_index, "folded_message_count": folded_count, "has_working_state": bool(working_state)})`；
   - **采用 `role="user"` 而非 `role="system"` 的架构原因**：
     1. 彻底保持 `request_messages[0]`（`role="system"`）跨轮字节级不可变，最大化 Prompt Cache 前缀命中率；
     2. 100% 兼容禁止对话中段出现 `role="system"` 消息的 OpenAI/DeepSeek/Gemini 兼容端点；
     3. 当 `working_state` 非空时，`## Working State Anchor` 区块由 `build_anchored_summary_message` 强制拼接（不依赖自定义 `Summarizer` 是否记得复述），从结构上彻底杜绝多轮压缩后的任务目标与约束失忆。

#### 3.2.5 `CompactionMiddleware`

```python
class CompactionMiddleware(BaseMiddleware):
    """Cache-Aware 高水位带冷却上下文压缩中间件（挂载于 before_model）。"""

    name: str = "compaction"

    def __init__(
        self,
        *,
        keep_recent_groups: int = 3,
        summarizer: Summarizer | None = None,
        max_summary_chars: int = 2_400,
        token_counter: TokenCounter | None = None,
        token_counter_factory: Callable[[str], TokenCounter] = create_token_counter,
        tracer: JsonlTracer | None = None,
        include_strict_tool_flag: bool = False,
    ) -> None: ...

    async def before_model(self, ctx: TurnContext) -> TurnContext: ...
```

**精确构造与运行规约**：
- **构造校验**：`keep_recent_groups < 1` 或 `max_summary_chars <= 0` 时立即抛出 `ValueError`。
- **并发与无状态设计**：不在实例上保存任何按 `run_id` 变化的可变压缩状态（冷却状态归属 `RunSnapshot.last_compact_turn` / `TurnContext.last_compact_turn`，工作锚点归属 `RunSnapshot.working_state`），仅缓存只读 `TokenCounter` 与 `OutputSchema`，天然支持单实例挂载于高并发共享 `Runner` 零串扰、零内存泄漏。

---

## 4. 关键状态流转与集成契约

### 4.1 `CompactionMiddleware.before_model(ctx)` 精确执行管线

```
1. 协作取消检查：若 ctx.cancel_event is not None and ctx.cancel_event.is_set() -> 原样返回 ctx
2. 配置边界检查：
     max_tokens = ctx.config.max_context_tokens
     ratio = ctx.config.compact_high_watermark_ratio
     若 max_tokens <= 0 或 ratio <= 0.0 -> 视为禁用，直接返回 ctx
3. 滞回冷却检查（兼容独立单测与 Runner 双向同步）：
     last_compact = max(ctx.snapshot.last_compact_turn, ctx.last_compact_turn)
     cooldown = ctx.config.compact_cooldown_turns
     若 cooldown > 0 且 (ctx.snapshot.turn_count - last_compact) < cooldown ->
       处于冷却期，保护 Prompt Cache，直接返回 ctx
4. 全量真实上下文水位计算（审计硬伤 3）：
     counter = _get_token_counter(ctx.agent.model)
     estimate = await estimate_turn_context_tokens(
         ctx, counter, include_strict_tool_flag=self._include_strict_tool_flag
     )
     before_tokens = estimate.total_tokens
     若 before_tokens / max_tokens < ratio -> 未达高水位，直接返回 ctx
5. 不可变前缀剥离 + 原子成组切分：
     a) 剥离 snapshot.messages 头部连续的 role=="system" 消息作为 leading_system（通常为空，若存在绝不改动）
     b) groups = group_messages_atomically(body_messages)
     c) 若 len(groups) <= self._keep_recent_groups -> 活跃窗口无可折叠历史，直接返回 ctx
     d) middle_groups = groups[:-self._keep_recent_groups]
        recent_groups = groups[-self._keep_recent_groups:]
     e) 若 recent_groups[0] 仅含孤立 role=="tool" 且 len(recent_groups) > 1 ->
          将其移入 middle_groups，避免保留区首条为孤儿 tool
     f) 无效重折叠防护：若 middle_groups 仅含 1 条既有 compaction_summary 消息（无新增可折叠消息）->
          直接返回 ctx（不更新 last_compact_turn，不发 Trace）
6. 生成摘要（支持可插拔 Summarizer + 故障降级）：
     t0 = time.perf_counter()
     used_fallback = False
     调用自定义 summarizer（若配置）或默认 deterministic_rule_summarizer；
       - asyncio.CancelledError -> 立即向上传播（snapshot.messages 尚未改动，零脏写）
       - 自定义 summarizer 抛出其他 Exception -> 置 used_fallback = True，降级调用 deterministic_rule_summarizer
     summary_msg = build_anchored_summary_message(
         summary_body,
         working_state=ctx.snapshot.working_state,
         folded_count=len(middle_messages),
         turn_index=ctx.snapshot.turn_count,
     )
7. 原子替换消息与双向同步冷却轮次：
     new_messages = [*leading_system, summary_msg, *recent_messages]
     ctx.snapshot.messages = new_messages
     ctx.last_compact_turn = ctx.snapshot.turn_count
     ctx.snapshot.last_compact_turn = ctx.snapshot.turn_count
     # 注：Runner 单轮 finally 亦会同步 snapshot.last_compact_turn = ctx.last_compact_turn
8. 同口径重算 after_tokens 并发射 Trace：
     new_request_messages = (
         [Message(role="system", content=estimate.system_prompt), *new_messages]
         if estimate.system_prompt
         else list(new_messages)
     )
     after_tokens = counter.count_messages(
         new_request_messages,
         tools=list(estimate.tool_schemas) or None,
     )
     saved_tokens = max(0, before_tokens - after_tokens)
     若 self._tracer is not None -> 发射 "context_compacted" Trace 事件
9. 返回 ctx（随后 Runner._call_model_turn 立即以最新 snapshot.messages 组装请求，
   request_messages[0] 的 Agent System Prompt 字节级 100% 不变！）
```

### 4.2 与 `Runner` / `Guardrails` / 既有中间件的推荐装配契约

因 `MiddlewareChain` 遵循**洋葱模型**（`before_*` 正序入、`after_*` 逆序出），推荐在 `Runner` 中按以下顺序装配中间件：

```python
runner = Runner(
    provider=provider,
    tracer=tracer,
    middlewares=[
        TokenBudgetMiddleware(),        # before_model 第1（预算熔断先于压缩）
        OffloadMiddleware(store, tracer=tracer),  # after_tool 在 DoomLoop 之后落盘
        DoomLoopMiddleware(),           # after_tool 先于 Offload 观察原始 "Tool error" 前缀
        CompactionMiddleware(tracer=tracer),      # before_model 最后（发模型前压紧上下文）
    ],
)
```

该装配顺序保证 4 条关键生产协同不变量：
1. **安全脱敏先于落盘**：`Runner` 固定先执行 `agent.tool_output_guardrails` 再执行 `after_tool`，因此含敏感密钥的大输出会先脱敏再写入 `FileOffloadStore`，磁盘不落明文密钥。
2. **报错识别先于落盘**：`after_tool` 逆序执行，`DoomLoopMiddleware` 先看到原始 `"Tool error ..."` 前缀完成连续报错计数，之后 `OffloadMiddleware` 再对超长输出做落盘摘要，避免卸载摘要掩盖错误前缀。
3. **硬预算先于压缩**：`before_model` 正序执行，`TokenBudgetMiddleware` 若已超预算立即短路，不浪费摘要计算。
4. **API 校准共享（可选最佳实践）**：若对非 OpenAI 模型的 `ApiCalibratedCounter` 希望与 `Runner` 共享校准系数，调用方可向 `Runner(token_counter_factory=shared_factory)`、`CompactionMiddleware(token_counter_factory=shared_factory)` 与 `OffloadMiddleware(token_counter_factory=shared_factory)` 传入同一按模型名缓存的工厂闭包，零核心改造即可共享 EWMA 校准状态。

### 4.3 `examples/05_context_governance.py` 演示契约

- 命令行接口：支持 `--offline`（默认关闭或显式传入 `--offline` 离线运行，零 API Key、零外网请求）。
- `--offline` 演示包含两大可观测闭环：
  1. **场景 A（大工具输出 Offload + `read_offload_slice` 翻页/关键词检索）**：工具返回超阈值多行日志 → `OffloadMiddleware` 自动落盘并返回精简预览（发射 `context_offload`）→ 模型调用 `read_offload_slice(ref_id=..., keyword="ERROR", offset=1, limit=...)` 与翻页检索定位目标记录 → 证明 `read_offload_slice` 自身未触发递归卸载。
  2. **场景 B（高水位触发压缩 + 滞回冷却 + `working_state` 抗压缩锚点 + System Prefix 字节级不变）**：预置 `working_state` 与含工具 Schema 的 Agent，连续多轮工具调用越过 `compact_high_watermark_ratio` → 触发首次压缩（发射 `context_compacted`，打印 `before_tokens` / `after_tokens` / `saved_tokens`、验证 `request_messages[0]` 哈希不变与 `working_state` 完整保留）→ 后续冷却期内高水位轮次明确跳过压缩 → 打印 Trace 汇总并退出码 `0`。

---

## 5. 边界条件、错误兜底与并发/取消要求

| 边界场景 | 预期行为与兜底策略 |
| :--- | :--- |
| `run_id` / `ref_id` 含 `../`、`..\`、`/etc/passwd`、`C:\a`、`NUL`、`\x00` 或目标/父目录为 symlink | `validate_offload_id` 与双重路径检查立即抛 `OffloadPathError`，绝不触碰越界磁盘文件 |
| 跨 Run 调用 `read_offload_slice(ref_id=other_run_ref_id)` | 工具强制从 `ctx.snapshot.run_id` 取命名空间，在当前 Run 目录下不存在 → 抛 `OffloadNotFoundError`（`Runner` 回告 `"Tool error (read_offload_slice): ..."`），彻底阻断越权 |
| 单行超大文本（如 100 KB 压缩 JSON，`line_count == 1`）落盘或切片读取 | `put` 严格保证 `len(preview) <= preview_max_chars`；`read_slice` 严格受 `max_slice_chars` 截断并置 `truncated=True`，绝不撑爆上下文 |
| `read_slice` 传入 `offset > total_lines` 或关键词零匹配 | 安全返回 `content=""`, `start_line=0`, `end_line=0`, `truncated=False`（关键词模式附 `matched_lines=0`），不抛索引异常 |
| `read_offload_slice` 返回值本身超过 `offload_token_threshold` | `OffloadMiddleware` 强制跳过 `READ_OFFLOAD_SLICE_TOOL_NAME`，原样透传，绝不递归落盘 |
| `offload_token_threshold <= 0` 或 `max_context_tokens <= 0` 或 `compact_high_watermark_ratio <= 0` | 视为禁用对应治理动作，原样透传不报错、不除零 |
| `store.put` 遭遇 `OSError`（磁盘只读/满） | 降级为内存有界头尾截断提示并记录 `context_offload_failed` Trace，不炸毁主运行；`OffloadPathError` 与 `CancelledError` 绝不吞掉 |
| `snapshot.messages` 组数 `<= keep_recent_groups` 或中段仅剩一条旧 `compaction_summary` | 跳过压缩，**不更新** `last_compact_turn`，**不发射** `context_compacted` |
| 自定义 `Summarizer` 抛出业务异常或网络超时 | 捕获非取消异常并自动回退 `deterministic_rule_summarizer`，Trace 标记 `summarizer_fallback=True`，主运行不中断 |
| `asyncio.CancelledError` 发生于 `store.put`、`read_slice` 或异步 `Summarizer` 中 | 绝不吞掉，立即传播；`CompactionMiddleware` 仅在摘要完整产出后原子替换 `snapshot.messages`，取消时零脏写 |
| 同一 `OffloadMiddleware` / `CompactionMiddleware` / `FileOffloadStore` 被多个并发 Run 共享 | Offload 按 `run_id` 分目录且 `ref_id` 含随机后缀原子写入；Compaction 零实例级 per-run 可变状态，多协程并发零串扰、零内存泄漏 |

---

## 6. 可测验收清单（AC1–AC6）

> 所有单元测试均须 100% 离线、确定性通过（不依赖外网与真实 LLM API Key）。

- **AC1（`FileOffloadStore` 落盘、受控切片、非阻塞 I/O 与路径安全）**
  - 验证 `FileOffloadStore` 符合 `OffloadStore` Protocol；`put` 将内容原子持久化至 `<base_dir>/<run_id>/offloads/<ref_id>.txt`，返回的 `OffloadRef` 精确匹配 `byte_size`、`line_count`、`token_count`，且 `preview` 包含头尾片段并严格满足 `len(preview) <= preview_max_chars`（含超长单行文本用例）；
  - 验证 `read_slice` 的 1-based 分页（`offset`、`limit`、`start_line`、`end_line`、`total_lines`、`truncated`、`max_slice_chars` 截断与越界空页）以及大小写不敏感 `keyword` 过滤（精确 `matched_lines`、真实行号 `L{lineno}: ...` 标记与连续翻页 `offset=end_line + 1`）；
  - 验证路径穿越与恶意 ID（`../evil`、`a/b`、`a\b`、`/abs`、`NUL`、symlink）一律抛出 `OffloadPathError`，不存在的 `ref_id` 抛出 `OffloadNotFoundError`；
  - 验证大文件 `put` 与 `read_slice` 经 `asyncio.to_thread` 执行，事件循环中并发协程可及时调度不被阻塞。

- **AC2（`OffloadMiddleware` 自动卸载、防递归与 `read_offload_slice` 跨 Run 隔离）**
  - 验证输出 Token `<= offload_token_threshold` 时不落盘原样透传；`> offload_token_threshold` 时自动落盘并返回含 `ref_id`、总行数/Token 数、预览与 `read_offload_slice` 引导的紧凑摘要，且 `JsonlTracer` 记录 `context_offload`（含 `saved_tokens > 0`、`raw_tokens`、`summary_tokens`、`ref_id`）；
  - 验证 `read_offload_slice` 自身输出即便远超 `offload_token_threshold` 也绝不触发递归卸载；
  - 验证 `create_offload_tools(store)` 返回的 `read_offload_slice` 具备 `risk="read_only"`、`idempotency="idempotent"`，其参数 JSON Schema 中**不包含 `run_id`**；验证 Run B 调用 `read_offload_slice` 读取 Run A 落盘的 `ref_id` 必然失败，彻底防止跨 Run 越权。

- **AC3（全量真实上下文水位计算与精准触发 — 审计硬伤 3 专项验证）**
  - 验证 `estimate_turn_context_tokens` 同时计入静态/动态（含异步 `InstructionsProvider`）`system_prompt`、`output_type` 降级指令、`agent.tools`、`agent.handoffs` Schema 与 `snapshot.messages`，结果与 `Runner._call_model_turn` 的 `local_prompt_estimate` 一致；
  - 构造专项回归用例：使 `snapshot.messages` 单独占比低于 `compact_high_watermark_ratio`（例如 45% < 75%），但加上 `system_prompt` 与 `tools`/`handoffs` Schema 后总占比达到/超过 75%，断言 `CompactionMiddleware` **准确触发压缩**；反之总占用低于水位时不触发；
  - 验证 `context_compacted` Trace 准确记录同口径 `before_tokens`、`after_tokens` 与 `saved_tokens`。

- **AC4（滞回冷却保护、不可变 System Prefix 与跨轮/恢复持久化）**
  - 验证触发压缩后 `ctx.last_compact_turn` 与 `ctx.snapshot.last_compact_turn` 均同步更新为当前 `turn_count`；
  - 在多轮 `Runner` 运行及 `resume_from_snapshot` 续聊场景下，验证冷却期内（`turn_count - last_compact_turn < compact_cooldown_turns`）即使上下文再次超过高水位也**绝不重复压缩**，待冷却期满（`>= compact_cooldown_turns`）后再次正常触发；
  - 通过记录每次送入 `ModelProvider.stream` 的 `request_messages[0]`，断言跨压缩前后首条 `role="system"` 消息**字节级 100% 一致**（且 `snapshot.messages` 中若存在手动前导 `system` 消息亦原样不动）。

- **AC5（`tool_call_id` 原子成组保护、抗压缩 `working_state` 锚点与可插拔 `Summarizer`）**
  - 构造含并发多工具调用（单个 `assistant(tool_calls=[c1, c2])` 配对多个 `role="tool"`）且切分边界紧邻工具轮的会话历史，断言压缩后保留最近 `keep_recent_groups` 组完整对话，且全历史**零孤儿 `role="tool"`、零悬空 `tool_calls`**；
  - 验证 `ctx.snapshot.working_state`（含目标、已完成关键里程碑、阻塞/约束及自定义字段）经单次与连续两次压缩后均无损出现在锚定摘要消息中，且 `snapshot.working_state` 本身未被破坏；验证中段包含的 Offload `ref_id` 在默认规则摘要中得以保留；
  - 验证同步与异步自定义 `Summarizer` 回调均正常工作；自定义 `Summarizer` 抛普通异常时优雅回退默认确定性规则摘要器（Trace 标记 `summarizer_fallback=True`），抛 `asyncio.CancelledError` 时原样传播且不污染原 `snapshot.messages`；验证并发双 Run 共享同一中间件实例零串扰。

- **AC6（端到端集成、离线演示与工程质量门禁）**
  - 验证在推荐装配顺序下，`Runner` 联调 `ToolOutputGuardrail` + `TokenBudgetMiddleware` + `OffloadMiddleware` + `DoomLoopMiddleware` + `CompactionMiddleware` 正常协作（脱敏先于落盘、错误先入 DoomLoop 再落盘、压缩先于模型调用）；
  - 验证 `python examples/05_context_governance.py --offline` 离线零密钥完整跑通 Offload 落盘切片检索与高水位带冷却压缩演示并正常退出；
  - 验证 `src/core/`、`src/providers/`、`pyproject.toml` 零改动；全量 `pytest`、`mypy src`（strict）、`ruff check src tests examples` 全部 0 错误通过。
