# Step 6 规格书：SQLite 会话持久化、双检查点 WAL 崩溃续跑、多轮续聊与轻量 Eval 回归套件

- **状态**：待开发实现（基于已冻结的 [ADR-001](../adr/ADR-001-contract-extensions.md)、[Step 2 规格书](./step2_spec.md) 与 [Step 5 规格书](./step5_spec.md)）
- **日期**：2026-12-19
- **适用范围**：
  - `src/governance/wal_store.py`（新增）、`src/governance/recovery.py`（新增）、`src/governance/__init__.py`（扩展导出）
  - `src/core/runner.py`（最小增量接入 `session_store`、双检查点与统一 `resume()` / `resume_streamed()`）
  - `src/evals/__init__.py`、`src/evals/types.py`、`src/evals/runner.py`、`src/evals/suites.py`（新增，精干 4 文件 ~300–350 行）
  - `examples/06_wal_resume_and_eval.py`（新增）及全量离线单元测试 `tests/`
- **架构红线**：
  - **零新增第三方依赖**：严禁修改 `pyproject.toml`（持久化仅用 Python 3.12 标准库 `sqlite3`，零 `aiosqlite` 依赖）；
  - **核心冻结契约零改动**：严禁修改 `src/core/types.py`、`src/core/protocols.py`、`src/core/exceptions.py` 与 `src/core/trace.py`；
  - **`Runner` 解耦持久化实现**：`src/core/runner.py` 仅依赖冻结的 `SessionStore` Protocol 与 `src/governance/recovery.py` 纯恢复辅助，不直接耦合 `SqliteSessionStore`。

---

## 1. 核心目标与非目标

### 1.1 核心目标
1. **标准库 SQLite 持久化与并发安全（`src/governance/wal_store.py`）**：
   - 实现 `SqliteSessionStore`，100% 兼容冻结的 `src.core.protocols.SessionStore` Protocol；
   - 启用 `PRAGMA journal_mode=WAL`、`PRAGMA busy_timeout=5000`、`PRAGMA foreign_keys=ON`，通过**单连接（`check_same_thread=False`）+ 实例级 `asyncio.Lock` 串行化 + `asyncio.to_thread`** 执行全部读写，彻底杜绝并发工具调用下的 `database is locked`、跨线程异常与事件循环阻塞；
   - 提供完整 JSON 往返无损的 `run_snapshots` 表（支持按 `(run_id, turn_count, seq)` 查询最新快照）与以 `execution_key` 为主键的 `tool_executions` WAL 账本表，并补充 `load_tool_record(execution_key)`、`list_run_tool_records(run_id)`、幂等 `aclose()` 与 `async with` 生命周期管理。
2. **步级双检查点 WAL 崩溃恢复与统一 `Runner.resume()`（`src/governance/recovery.py` + `src/core/runner.py` 最小增量）**：
   - **修复审计硬伤 1（双检查点持久化）**：`Runner.__init__` 新增可选 `session_store: SessionStore | None = None`。当 `session_store` 存在时严格落盘：① Pre-tool checkpoint（`assistant` 含 `tool_calls`/`extra_content`/`reasoning_content` 追加至 `snapshot.messages` 后、派发任意工具**之前**）；② Tool-level WAL（工具执行前写入 `PENDING`，执行完成后即时原子更新 `SUCCEEDED`/`FAILED`，护栏硬阻断记 `BLOCKED`，触发 Offload 时记录 `offload_ref_id`）；③ Post-turn / Paused / Terminal checkpoint；
   - **统一持久化恢复入口 `Runner.resume(...)`**（及 `resume_streamed(...)`）：从 `session_store.load_latest_snapshot(run_id)` 加载最新快照，按 `agent_registry` 或 `handoffs` 图 BFS 反查 `active_agent`，统一收口三大分支：
     - **分支 A（正常多轮续聊）**：`status == "completed"` + `user_input` -> 延续原 `run_id`、历史、累计 Token、`last_compact_turn` 与 `working_state`；
     - **分支 B（HITL `paused` 恢复）**：`status == "paused"` + `resolutions` -> 复用 Step 2 审批结清逻辑并同步更新 WAL（`approve` -> `PENDING -> SUCCEEDED/FAILED`，`reject` -> `BLOCKED`，`provide_result` -> `SUCCEEDED`），支持部分分步裁决持久化；
     - **分支 C（崩溃中段续跑）**：`status == "running"` 且尾部存在未配齐 `role="tool"` 回复的 `assistant(tool_calls)` -> 核对当轮 WAL 记录：已 `SUCCEEDED`/`FAILED`/`BLOCKED` 直接回放绝不重跑；幂等工具安全补跑；非幂等 `PENDING` 原子置 `UNCERTAIN` 并按 `config.resume_uncertain_policy`（`"pause"` 生成 `PendingApproval(kind="uncertain_recovery")` 挂起等待裁决；`"inspect"` 注入明确警告 `role="tool"` 消息严禁盲目重试并推进下一轮推理）。
3. **轻量、反循环论证的 Eval 回归套件（`src/evals/`）**：
   - **采纳审计第 7 点**：通过透明 `RecordingModelProvider` 直接基于发往 Provider 的真实序列化 `messages` + `tools` 计算跨轮 **真实前缀稳定率（`prefix_match_ratio`）**，**严禁仅读取 Mock 写死的 `prompt_cache_hit_tokens` 做自证**；同时支持可选 `.env` 真实端点在线评测；
   - 内置 6 个核心回归场景，一键汇总 5 项指标（任务成功率、护栏拦截率、前缀稳定率、Offload 省 Token 比例、WAL 恢复正确率）并导出 JSON 与 Markdown 报告。
4. **离线一键端到端示例（`examples/06_wal_resume_and_eval.py`）**：
   - 零 API Key 一键演示 WAL 崩溃重启双策略（`pause` + `inspect`）、跨实例多轮续聊，并运行完整 6 场景离线 Eval 回归套件打印指标报告。

### 1.2 非目标（严控复杂度）
- **不引入外部数据库驱动或 ORM**：不使用 `aiosqlite` / `sqlalchemy` / PostgreSQL / Redis；第三方可通过实现冻结的 `SessionStore` Protocol 自行扩展分布式存储。
- **不引入分布式锁、后台 GC 线程或历史快照自动清理调度器**：单机多协程并发通过单库 WAL + `asyncio.Lock` 解决，文件清理与归档由业务层按需管理。
- **不修改 Step 1–Step 5 既有公开行为**：`session_store=None` 时 `Runner` 零额外开销、100% 保持原语义；`resume_from_snapshot` / `resume_streamed_from_snapshot` 保持完全向后兼容。
- **不做重型评测平台 / LLM-as-a-Judge / Web Dashboard**：`src/evals/` 严格控制在 4 个精干文件（~300–350 行），聚焦确定性工程指标回归与结构化报告导出。

---

## 2. 模块清单与改动边界

| 文件路径 | 变更类型 | 核心职责 |
| :--- | :--- | :--- |
| `src/governance/wal_store.py` | **新增** | `SessionStoreError`、`serialize_snapshot`、`deserialize_snapshot`、`SqliteSessionStore`（`sqlite3` + WAL + 单锁串行 `to_thread`） |
| `src/governance/recovery.py` | **新增** | `make_execution_key`、`extract_offload_ref_id`、`resolve_active_agent`、`find_unpaired_assistant_turn`、`ToolRecoveryAction`、`TurnRecoveryPlan`、`plan_crashed_turn_recovery`、`format_uncertain_inspect_warning`、`format_uncertain_pause_reason` |
| `src/governance/__init__.py` | **修改** | 追加导出 `wal_store.py` 与 `recovery.py` 全部公开符号 |
| `src/core/runner.py` | **增量修改** | `Runner.__init__` 增加 `session_store`；接入 Pre-tool / Tool-level WAL / Post-turn / Terminal 检查点；新增 `Runner.resume()`、`Runner.resume_streamed()` 与 Branch C 恢复调度；Branch B 同步更新 WAL |
| `src/evals/types.py` | **新增** | `RecordedModelRequest`、`EvalCase`、`EvalCaseResult`、`EvalSuiteSummary`、`EvalReport`（含 `to_dict` / `to_json` / `to_markdown`） |
| `src/evals/runner.py` | **新增** | `serialize_request_for_prefix`、`compute_prefix_match_metrics`、`RecordingModelProvider`、`EvalRunner`、`create_online_provider_from_env`、`export_report_json`、`export_report_markdown` |
| `src/evals/suites.py` | **新增** | 6 个内置回归场景与 `build_default_eval_suite()` |
| `src/evals/__init__.py` | **新增** | 统一导出 `src/evals` 公开类型、评测引擎与默认套件 |
| `examples/06_wal_resume_and_eval.py` | **新增** | 离线一键演示 WAL 崩溃重启双策略 + 多轮续聊 + 完整 6 场景 Eval 回归套件并打印报告（支持可选 `--online`） |
| `tests/test_wal_store.py`、`tests/test_wal_recovery.py`、`tests/test_evals.py` | **新增测试** | 全量离线单元测试，严格覆盖 AC1–AC6 |

> 全部新增与修改代码须遵循 `from __future__ import annotations`，满足 `mypy src`（strict）与 `ruff check src tests examples`，并延续项目高信噪比中文注释规范。

---

## 3. 精确模块设计与类型契约

### 3.1 `src/governance/wal_store.py`

#### 3.1.1 受控异常与快照序列化工具

```python
from __future__ import annotations

from pathlib import Path
from typing import Literal

from src.core.exceptions import AgentRuntimeError
from src.core.types import (
    Message,
    PendingApproval,
    RunSnapshot,
    ToolCall,
    ToolExecState,
    ToolExecutionRecord,
)

SNAPSHOT_SCHEMA_VERSION: int = 1


class SessionStoreError(AgentRuntimeError):
    """SQLite 会话快照或 WAL 工具账本持久化错误（含已关闭连接访问与记录缺失）。"""


def serialize_snapshot(snapshot: RunSnapshot) -> str:
    """将 RunSnapshot 全部 18 个字段无损序列化为 UTF-8 JSON 字符串（含 schema_version）。"""


def deserialize_snapshot(raw_json: str) -> RunSnapshot:
    """将持久化的 JSON 字符串无损还原为 RunSnapshot（完整保留 extra_content、metadata 与 None 语义）。"""
```

**无损序列化字段清单（100% 覆盖 `RunSnapshot` 全部字段）**：
- 顶层标量与结构字段：`schema_version`、`run_id`、`root_agent`、`active_agent`、`turn_count`、`handoff_count`、`subagent_depth`、`sandbox_workspace_dir`、`sandbox_container_id`、`total_input_tokens`、`total_output_tokens`、`cached_input_tokens`、`status`、`termination_reason`、`last_compact_turn`、`final_output_parsed`、`working_state`。
- `messages` 逐条保留：`role`、`content`（严格区分 `None` 与 `""`）、`name`、`tool_call_id`、`metadata`（完整保留 `reasoning_content`、`compaction_summary` 等任意键值）与 `tool_calls`；每条 `ToolCall` 完整保留 `id`、`name`、`arguments_json`、`arguments`、`extra_content`（如 Gemini `thought_signature`，严格区分 `None` 与字典）。
- `pending_approvals` 逐条保留：`execution_key`、`tool_call_id`、`tool_name`、`arguments_json`、`kind`、`reason`。
- 若反序列化遇到损坏 JSON 或缺少必需核心键，抛出 `SessionStoreError`。

#### 3.1.2 SQLite 表结构与 PRAGMA 契约

连接打开后**立即**按序执行以下 PRAGMA（均在同步连接初始化方法中执行）：
```sql
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;
PRAGMA synchronous=NORMAL;
```
> 注：对 `:memory:` 数据库执行 `PRAGMA journal_mode=WAL` 时 SQLite 会静默返回 `memory`，不报错；磁盘文件数据库必须返回 `wal`。`synchronous` 支持构造参数覆写（`"NORMAL"` 或 `"FULL"`，默认 `"NORMAL"`）。

DDL 表结构（`init_schema()` 幂等执行）：
```sql
CREATE TABLE IF NOT EXISTS run_snapshots (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    turn_count INTEGER NOT NULL,
    active_agent TEXT NOT NULL,
    status TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_snapshots_lookup
    ON run_snapshots (run_id, turn_count DESC, seq DESC);

CREATE TABLE IF NOT EXISTS tool_executions (
    execution_key TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    turn_index INTEGER NOT NULL,
    tool_call_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    args_json TEXT NOT NULL,
    idempotency TEXT NOT NULL CHECK (idempotency IN ('idempotent', 'non_idempotent')),
    state TEXT NOT NULL CHECK (state IN ('PENDING', 'SUCCEEDED', 'FAILED', 'BLOCKED', 'UNCERTAIN')),
    result_text TEXT,
    offload_ref_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tool_executions_run_turn
    ON tool_executions (run_id, turn_index, rowid);
```

#### 3.1.3 `SqliteSessionStore` 类签名与并发模型

```python
class SqliteSessionStore:
    """基于标准库 sqlite3 的会话与 WAL 工具账本持久化存储，100% 兼容 SessionStore Protocol。"""

    def __init__(
        self,
        db_path: str | Path,
        *,
        busy_timeout_ms: int = 5_000,
        synchronous: Literal["NORMAL", "FULL"] = "NORMAL",
    ) -> None: ...

    @property
    def db_path(self) -> str: ...

    @property
    def is_closed(self) -> bool: ...

    async def __aenter__(self) -> SqliteSessionStore:
        """进入异步上下文时幂等初始化表结构并返回自身。"""

    async def __aexit__(self, *_: object) -> None:
        """退出异步上下文时可靠关闭 SQLite 连接（确保 Windows 下释放文件句柄）。"""

    async def aclose(self) -> None:
        """幂等关闭底层 SQLite 连接；重复调用无副作用。"""

    # ---- SessionStore Protocol 必需方法（100% 签名一致） ----

    async def init_schema(self) -> None: ...

    async def save_snapshot(self, snapshot: RunSnapshot) -> None: ...

    async def load_latest_snapshot(self, run_id: str) -> RunSnapshot | None: ...

    async def record_tool_pending(self, record: ToolExecutionRecord) -> None: ...

    async def update_tool_state(
        self,
        execution_key: str,
        state: ToolExecState,
        *,
        result_text: str | None = None,
        offload_ref_id: str | None = None,
    ) -> None: ...

    async def list_turn_tool_records(
        self,
        run_id: str,
        turn_index: int,
    ) -> list[ToolExecutionRecord]: ...

    # ---- 扩展只读查询辅助方法 ----

    async def load_tool_record(self, execution_key: str) -> ToolExecutionRecord | None: ...

    async def list_run_tool_records(self, run_id: str) -> list[ToolExecutionRecord]: ...

    async def list_snapshots(self, run_id: str) -> list[RunSnapshot]: ...
```

**精确并发与事务规约**：
1. **构造校验**：`busy_timeout_ms < 0` 或 `synchronous not in ("NORMAL", "FULL")` 时抛出 `ValueError`；当 `str(db_path) != ":memory:"` 时在打开连接前自动创建父目录 `Path(db_path).parent.mkdir(parents=True, exist_ok=True)`。
2. **单连接 + 单 `asyncio.Lock` + `asyncio.to_thread`**：
   - 实例持有 `_lock = asyncio.Lock()` 与 `_conn: sqlite3.Connection | None = None`；
   - 所有公开异步方法统一经内部辅助 `async def _run_serialized(self, fn, *args)` 执行：
     ```python
     async with self._lock:
         if self._closed:
             raise SessionStoreError("SqliteSessionStore is already closed.")
         return await asyncio.to_thread(fn, *args)
     ```
   - 底层连接以 `sqlite3.connect(self._db_path, timeout=self._busy_timeout_ms / 1000.0, check_same_thread=False)` 惰性打开（`row_factory = sqlite3.Row`），且受 `_lock` 保护，任意时刻最多仅有一个工作线程操作该连接，彻底消除 `sqlite3.ProgrammingError` 跨线程异常与并发写锁冲突。
   - 若调用方未先显式调用 `init_schema()` 即直接读写，内部 `_ensure_ready_sync()` 自动幂等建表，避免误用报错；同时 `init_schema()` 本身亦可随时显式重复调用。
3. **方法级语义**：
   - `save_snapshot(snapshot)`：调用 `serialize_snapshot(snapshot)` 并在 `with conn:` 事务中插入 `run_snapshots(run_id, turn_count, active_agent, status, snapshot_json, created_at)`。
   - `load_latest_snapshot(run_id)`：执行 `SELECT snapshot_json FROM run_snapshots WHERE run_id = ? ORDER BY turn_count DESC, seq DESC LIMIT 1`，无记录返回 `None`，否则 `deserialize_snapshot(...)`。
   - `list_snapshots(run_id)`：按 `ORDER BY seq ASC` 返回该 `run_id` 全部历史快照（供测试/审计核验双检查点落盘序列）。
   - `record_tool_pending(record)`：使用 `INSERT INTO tool_executions (...) VALUES (...) ON CONFLICT(execution_key) DO UPDATE SET run_id = excluded.run_id, turn_index = excluded.turn_index, tool_call_id = excluded.tool_call_id, tool_name = excluded.tool_name, args_json = excluded.args_json, idempotency = excluded.idempotency, state = excluded.state, result_text = excluded.result_text, offload_ref_id = excluded.offload_ref_id, updated_at = excluded.updated_at`（支持幂等工具重跑及人工 `approve` 将 `UNCERTAIN` 切回 `PENDING`）。
   - `update_tool_state(execution_key, state, *, result_text=None, offload_ref_id=None)`：原子更新 `state` 与 `updated_at`；其中 `result_text` 与 `offload_ref_id` 若传入非 `None` 则覆盖（`COALESCE(?, result_text)` 语义，避免仅状态迁移时意外抹除既有字段，如 `PENDING -> UNCERTAIN` 时保留或显式写入警告正文）。若 `cursor.rowcount == 0`（目标 `execution_key` 不存在），立即抛出 `SessionStoreError(f"Tool execution record not found: '{execution_key}'.")`。
   - `list_turn_tool_records(run_id, turn_index)`：按 `ORDER BY rowid ASC` 返回该轮全部 `ToolExecutionRecord`。
   - `load_tool_record(execution_key)`：按主键查询单条记录，不存在返回 `None`。
   - `list_run_tool_records(run_id)`：按 `ORDER BY turn_index ASC, rowid ASC` 返回该 Run 全部工具执行记录。
   - `aclose()`：在 `async with self._lock:` 中，若 `self._conn is not None` 则经 `asyncio.to_thread(conn.close)` 关闭连接并将 `self._conn = None`、`self._closed = True`；已关闭时直接返回（幂等）。**Windows 句柄安全**：关闭后可立即安全删除 `.db` / `-wal` / `-shm` 文件。

---

### 3.2 `src/governance/recovery.py`

纯逻辑、无副作用的 WAL 键生成、Agent 反查、尾部未配对工具检测与崩溃恢复计划构建模块（不依赖 `SqliteSessionStore`，不反向导入 `src/core/runner.py`）。

```python
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from src.core.handoffs import Handoff
from src.core.types import (
    Agent,
    Message,
    RunConfig,
    RunSnapshot,
    ToolCall,
    ToolExecState,
    ToolExecutionRecord,
    ToolSpec,
)

ToolRecoveryKind = Literal[
    "already_in_messages",    # snapshot.messages 尾部已有配对 tool 消息，跳过防重复
    "replay_wal",             # WAL 状态为 SUCCEEDED / FAILED / BLOCKED -> 直接回放 result_text
    "rerun",                  # 安全补跑并更新 WAL（幂等工具，或无前置 UNCERTAIN 的未启动非幂等工具）
    "uncertain_pause",        # 非幂等 PENDING/UNCERTAIN 且 policy=="pause" -> 标 UNCERTAIN 并挂起
    "uncertain_inspect",      # 非幂等 PENDING/UNCERTAIN 且 policy=="inspect" -> 标 UNCERTAIN 并注入警告
    "defer_after_uncertain",  # 非幂等且无 WAL 记录，但同轮已有前置工具进入 UNCERTAIN -> 延后不盲目执行
    "handoff",                # 匹配当前 Agent 的 Handoff
    "unknown",                # 未注册工具
]


@dataclass(frozen=True)
class ToolRecoveryAction:
    """崩溃恢复对单条 ToolCall 的确定性处置动作。"""

    index: int
    call: ToolCall
    kind: ToolRecoveryKind
    execution_key: str
    spec: ToolSpec | None = None
    handoff: Handoff | None = None
    wal_state: ToolExecState | None = None
    replay_text: str | None = None
    had_pending_record: bool = False


@dataclass(frozen=True)
class TurnRecoveryPlan:
    """单轮崩溃中段恢复的完整规划视图（无副作用构建）。"""

    assistant_message: Message
    actions: tuple[ToolRecoveryAction, ...]
    has_uncertain_tools: bool


def make_execution_key(run_id: str, turn_index: int, tool_call_id: str) -> str:
    """生成确定性工具执行主键：'{run_id}:{turn_index}:{tool_call_id}'。"""


def extract_offload_ref_id(output: str) -> str | None:
    """从工具输出文本中提取 OffloadMiddleware 写入的 ref_id（如 'off_...'），未命中返回 None。"""


def resolve_active_agent(
    root_agent: Agent,
    target_name: str,
    agent_registry: Mapping[str, Agent] | None = None,
) -> Agent | None:
    """先查 agent_registry，未命中再从 root_agent 按 BFS 遍历 handoffs 图（以 id 防环）反查 active_agent。"""


def find_unpaired_assistant_turn(
    messages: Sequence[Message],
) -> tuple[Message, set[str]] | None:
    """检测消息尾部是否存在尚未配齐全部 role='tool' 响应的 assistant(tool_calls) 消息。"""


def format_uncertain_inspect_warning(call: ToolCall, execution_key: str) -> str:
    """生成 resume_uncertain_policy='inspect' 注入模型的显式防重放警告文本。"""


def format_uncertain_pause_reason(call: ToolCall, execution_key: str) -> str:
    """生成 resume_uncertain_policy='pause' 写入 PendingApproval.reason 的说明文本。"""


def format_deferred_after_uncertain_warning(call: ToolCall) -> str:
    """生成同轮存在前置 UNCERTAIN 工具时延后未启动非幂等工具的提示文本。"""


def plan_crashed_turn_recovery(
    snapshot: RunSnapshot,
    active_agent: Agent,
    turn_records: Sequence[ToolExecutionRecord],
    config: RunConfig,
    *,
    assistant_message: Message,
    already_paired_ids: set[str],
) -> TurnRecoveryPlan:
    """结合快照尾部与 WAL 账本，为当轮每条 tool_call 生成确定性恢复动作列表。"""
```

**核心判定规则（`find_unpaired_assistant_turn` 与 `plan_crashed_turn_recovery`）**：
1. **`find_unpaired_assistant_turn(messages)`**：
   - 从 `messages` 尾部向前扫描：连续收集尾部 `role == "tool"` 消息的 `tool_call_id` 集合 `paired_ids`，停在第一条非 `tool` 消息处。
   - 若该非 `tool` 消息满足 `msg.role == "assistant"` 且 `bool(msg.tool_calls)`：
     - 若所有 `tc.id in paired_ids` -> 返回 `None`（该轮工具回复已全部配齐，无需中段补齐，直接进入下一轮模型调用）；
     - 否则返回 `(msg, paired_ids)`。
   - 其余情形（空历史、尾部为 `user` 或无 `tool_calls` 的 `assistant`）返回 `None`。
2. **`plan_crashed_turn_recovery(...)`** 逐条判定（严格按 `assistant_message.tool_calls` 原序 `0..N-1`）：
   - 预扫描是否存在任意 `spec.idempotency == "non_idempotent"` 且 `rec.state in ("PENDING", "UNCERTAIN")` 的未配对工具 -> 得到 `has_uncertain`。
   - 对每条 `call`：
     1. `call.id in already_paired_ids` -> `already_in_messages`；
     2. `call.name in handoffs_by_name` -> `handoff`；
     3. `call.name not in tools_by_name` -> `unknown`；
     4. 匹配 `spec = tools_by_name[call.name]`，取 `rec = records_by_key.get(execution_key)`：
        - `rec is not None and rec.state in ("SUCCEEDED", "FAILED", "BLOCKED")` -> **`replay_wal`**（`replay_text = rec.result_text or ""`，**绝不重跑**）；
        - `rec is not None and rec.state in ("PENDING", "UNCERTAIN")`：
          - `spec.idempotency == "idempotent"` -> **`rerun`**（`had_pending_record=True`）；
          - `spec.idempotency == "non_idempotent"` -> 按 `config.resume_uncertain_policy` 归为 **`uncertain_pause`** 或 **`uncertain_inspect`**；
        - `rec is None`（崩溃前尚未调用该工具）：
          - `spec.idempotency == "idempotent"` -> **`rerun`**；
          - `spec.idempotency == "non_idempotent"` -> 若 `has_uncertain` 为 `True` 则归为 **`defer_after_uncertain`**（避免前置副作用不明时盲目触发后续副作用），否则归为 **`rerun`**。
3. **`format_uncertain_inspect_warning(call, execution_key)` 必含语义要素**：
   - 明确指出工具名 `call.name`、`tool_call_id`、`execution_key`；
   - 明确说明上次进程崩溃时该非幂等工具状态不明（WAL 已标记为 `UNCERTAIN`）；
   - 明确禁止模型盲目重复执行（`DO NOT blindly re-execute`），并指示先调用只读工具查询/核实外部状态。

---

### 3.3 `src/core/runner.py`（最小增量扩展）

#### 3.3.1 新增与扩展公开签名

```python
class Runner:
    def __init__(
        self,
        provider: ModelProvider,
        *,
        tracer: JsonlTracer | None = None,
        token_counter_factory: Callable[[str], TokenCounter] = create_token_counter,
        include_strict_tool_flag: bool = False,
        raise_on_limit: bool = False,
        middlewares: list[Middleware] | None = None,
        raise_on_guardrail: bool = False,
        session_store: SessionStore | None = None,  # Step 6 新增可选持久化存储
    ) -> None: ...

    async def resume(
        self,
        agent: Agent,
        run_id: str,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
        agent_registry: Mapping[str, Agent] | None = None,
    ) -> RunSnapshot:
        """从 session_store 加载指定 run_id 的最新快照，统一驱动多轮续聊、HITL 恢复与 WAL 崩溃续跑。"""

    async def resume_streamed(
        self,
        agent: Agent,
        run_id: str,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
        agent_registry: Mapping[str, Agent] | None = None,
    ) -> StreamedRunResult:
        """流式版本的持久化 resume()：先异步加载并 Fail-Fast 校验，再返回 StreamedRunResult。"""
```

> 既有 `run()`、`run_streamed()`、`resume_from_snapshot()`、`resume_streamed_from_snapshot()` 与 `as_tool()` 保持 100% 向后兼容；`resume_from_snapshot` / `resume_streamed_from_snapshot` 可同步增加默认 `agent_registry: Mapping[str, Agent] | None = None`。

---

### 3.4 `src/evals/`（轻量精干回归套件：4 文件 ~300–350 行）

#### 3.4.1 `src/evals/types.py`（~65 行）

```python
from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from src.core.protocols import ModelProvider

EvalMode = Literal["offline", "online"]
EvalCategory = Literal[
    "structured_output",
    "handoff",
    "guardrail",
    "offload",
    "compaction",
    "wal_recovery",
]


@dataclass(frozen=True)
class RecordedModelRequest:
    """RecordingModelProvider 捕获的单次真实发往上游的请求快照。"""

    call_index: int
    model: str
    system_content: str
    canonical_prompt: str  # 由真实 tools + serialized messages 组成的确定性前缀串
    prompt_chars: int


@dataclass(frozen=True)
class EvalCaseResult:
    """单个回归场景的执行指标明细。"""

    name: str
    category: EvalCategory
    passed: bool
    duration_ms: float
    details: str = ""
    # 关键专项指标（不适用当前场景时为 None，汇总时仅对有效场景求平均/比率）
    prefix_match_ratio: float | None = None
    system_prefix_stable: bool | None = None
    guardrail_intercepted: bool | None = None
    offload_raw_tokens: int = 0
    offload_saved_tokens: int = 0
    wal_recovery_ok: bool | None = None
    api_cache_hit_rate: float | None = None  # 仅真实在线模式采集，离线绝不作缓存友好性依据
    metrics: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class EvalSuiteSummary:
    """评测套件五大核心汇总指标。"""

    total_cases: int
    passed_cases: int
    task_success_rate: float
    guardrail_interception_rate: float | None
    avg_prefix_match_ratio: float | None
    offload_token_savings_ratio: float | None
    wal_recovery_accuracy: float | None
    total_duration_ms: float


@dataclass(frozen=True)
class EvalReport:
    """完整回归评测报告，支持 JSON 与 Markdown 一键导出。"""

    mode: EvalMode
    model: str
    created_at: str
    summary: EvalSuiteSummary
    results: tuple[EvalCaseResult, ...]

    def to_dict(self) -> dict[str, Any]: ...
    def to_json(self, *, indent: int = 2) -> str: ...
    def to_markdown(self) -> str: ...


# 场景执行器签名：接收评测模式、可选在线 Provider 与模型名，返回 EvalCaseResult
EvalCaseFn = Callable[[EvalMode, ModelProvider | None, str], Awaitable[EvalCaseResult]]


@dataclass(frozen=True)
class EvalCase:
    """单个可注册的回归评测用例。"""

    name: str
    category: EvalCategory
    description: str
    run_fn: EvalCaseFn
```

#### 3.4.2 `src/evals/runner.py`（~110 行）

```python
from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

from src.core.protocols import ModelProvider
from src.core.types import Message, ModelChunk
from src.evals.types import (
    EvalCase,
    EvalCaseResult,
    EvalMode,
    EvalReport,
    RecordedModelRequest,
)


def serialize_request_for_prefix(
    messages: Sequence[Message],
    tools: Sequence[dict[str, Any]],
) -> str:
    """基于真实发往 Provider 的 tools 与 _serialize_message(m) 生成确定性前缀序列串。"""


def common_prefix_len(a: str, b: str) -> int:
    """计算两个字符串的逐字符最长公共前缀长度。"""


def compute_prefix_match_metrics(
    requests: Sequence[RecordedModelRequest],
    *,
    agent_names: Sequence[str] | None = None,
) -> tuple[float | None, bool | None]:
    """计算同 Agent 相邻两轮请求的真实前缀稳定率（prefix_match_ratio）与 system 前缀字节稳定标志。"""


class RecordingModelProvider:
    """透明 ModelProvider 装饰器：记录每次真实请求序列化内容与响应 usage，零侵入适配离线/在线评测。"""

    def __init__(self, inner: ModelProvider) -> None: ...

    @property
    def requests(self) -> tuple[RecordedModelRequest, ...]: ...

    @property
    def api_cache_hit_rate(self) -> float | None: ...

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]: ...

    async def aclose(self) -> None: ...


def create_online_provider_from_env() -> tuple[ModelProvider, str]:
    """从 .env / 环境变量读取 OPENAI_BASE_URL、OPENAI_API_KEY、OPENAI_MODEL 构造在线 Provider；缺失即抛 UserError。"""


class EvalRunner:
    """轻量评测驱动器：串行运行套件、异常隔离、汇总五大指标并支持导出报告。"""

    def __init__(
        self,
        *,
        mode: EvalMode = "offline",
        online_provider: ModelProvider | None = None,
        model: str = "gpt-4o-mini",
    ) -> None: ...

    async def run_suite(self, cases: Sequence[EvalCase]) -> EvalReport: ...


def export_report_json(report: EvalReport, path: str | Path) -> Path: ...
def export_report_markdown(report: EvalReport, path: str | Path) -> Path: ...
```

**真实前缀稳定率精确计算口径（审计第 7 点核心防作弊契约）**：
1. `serialize_request_for_prefix(messages, tools)` 复用 `src/providers/openai_compat._serialize_message`：
   - 若 `tools` 非空，首行为 `"TOOLS:" + json.dumps(list(tools), sort_keys=True, ensure_ascii=False, separators=(",", ":"))`；
   - 每条消息依次追加 `"MSG:" + json.dumps(_serialize_message(m), sort_keys=True, ensure_ascii=False, separators=(",", ":"))`；
   - 以 `"\n"` 拼接为 `canonical_prompt`。
2. `compute_prefix_match_metrics(requests, agent_names=...)`：
   - 当 `agent_names` 提供（推荐直接从 `JsonlTracer.events` 中按序提取 `event_type == "model_response"` 对应的 `ev.agent`）且长度与 `requests` 一致时，仅对 `agent_names[i] == agent_names[i - 1]` 的相邻请求对计算；否则对 `requests[i].model == requests[i - 1].model` 的相邻对计算；
   - 对每个同 Agent 相邻请求对 `(prev, curr)`：
     - `pair_ratio = common_prefix_len(prev.canonical_prompt, curr.canonical_prompt) / max(1, len(curr.canonical_prompt))`；
     - `sys_ok = (prev.system_content == curr.system_content)`；
   - 汇总：`prefix_match_ratio = round(sum(pair_ratios) / len(pair_ratios), 4)`（无相邻对时返回 `None`）；`system_prefix_stable = all(sys_ok_list)`（无相邻对时返回 `None`）。
3. **严禁循环论证**：离线评测中 `prefix_match_ratio` **完全不读取** `TokenUsage.prompt_cache_hit_tokens`；即使 Mock 返回 `prompt_cache_hit_tokens=0` 也能准确度量真实前缀稳定率，即使 Mock 伪造 `prompt_cache_hit_tokens=999999` 一旦 System Prompt 或工具 Schema 发生动态抖动，`prefix_match_ratio` 也会立刻骤降并暴露问题！

#### 3.4.3 `src/evals/suites.py`（~160 行）

```python
from __future__ import annotations

from src.evals.types import EvalCase

def build_default_eval_suite() -> list[EvalCase]:
    """返回内置 6 个核心回归评测场景（100% 支持离线零密钥运行，同时兼容 .env 在线模式）。"""
```

内置 6 场景精确验收逻辑：

| # | 用例名 (`name`) | `category` | 核心验证逻辑与产出指标 |
| :-: | :--- | :--- | :--- |
| 1 | `structured_output_self_heal` | `structured_output` | 带 Pydantic `output_type` 的 Agent；离线首轮产出非法 JSON 触发 `output_validation_retry`，次轮自愈输出合法 JSON；校验 `status=="completed"`、`final_output_parsed` 合法及 2 轮 `prefix_match_ratio` |
| 2 | `multi_agent_handoff` | `handoff` | `Triage -> Specialist` Handoff；校验 `handoff_count >= 1`、`active_agent == "Specialist"`、发射 `handoff` Trace 且 `status=="completed"` |
| 3 | `parallel_input_guardrail_cutoff` | `guardrail` | `parallel` 输入护栏 + 慢流模型；护栏命中后立即以内部取消事件断流（外部 `cancel_event` 保持未置位），校验 `status=="tripped"`、`guardrail_tripwire` 事件与无残缺 assistant 写入，产出 `guardrail_intercepted=True` |
| 4 | `offload_token_savings` | `offload` | `OffloadMiddleware(FileOffloadStore)` + `read_offload_slice`；工具输出大段日志触发落盘，模型再调用 `read_offload_slice(keyword="ERROR")` 定位并作答；从 `context_offload` Trace 提取真实 `offload_raw_tokens` / `offload_saved_tokens` 并校验节省比例 `> 0.5` |
| 5 | `cache_aware_compaction_prefix` | `compaction` | `CompactionMiddleware` + `working_state` 锚点 + 滞回冷却；多轮工具调用越过水位触发 1 次压缩、冷却期内跳过重复压缩；由 `RecordingModelProvider` 计算真实 `prefix_match_ratio`（校验 `> 0.5`）与 `system_prefix_stable is True` |
| 6 | `wal_crash_recovery_non_idempotent` | `wal_recovery` | 真实临时 `SqliteSessionStore` + 跨实例重建 `Runner`；模拟同轮 `[idempotent_tool(SUCCEEDED), non_idempotent_tool(PENDING->CRASH)]`，依次验证 `pause`（零重放 + `uncertain_recovery` 挂起 + 人工 `provide_result` 结清）与 `inspect`（零重放 + 警告注入 + 查验后完成），校验 `wal_recovery_ok=True` |

---

## 4. 关键状态流转与集成契约

### 4.1 双检查点与工具级 WAL 精确落盘时序（`Runner` + `SessionStore`）

当 `self._session_store is not None` 时，执行管线按以下顺序落盘（`self._session_store is None` 时全部跳过，零开销）：

```
[Run / Continuation 启动]
  -> save_snapshot(snapshot)                                # 初始/续聊检查点（保底应对首轮流中崩溃）

每轮 _execute_loop:
  1..11. 护栏 / before_model / 模型流 / usage 累加 / after_model
  12. snapshot.messages.append(assistant_msg)               # 含 tool_calls / extra_content / reasoning_content
  12b. 若 response.tool_calls 非空:
       await save_snapshot(snapshot)                        # ★ 检查点 1：Pre-tool Checkpoint（派发任何工具前落盘）

  13. _execute_turn_actions -> _execute_function_tools:
       阶段 1（预处理，原序 0..N-1）:
         - skipped (已取消): 不写 WAL
         - paused (tool_guardrails action=="pause"): 不写 WAL（留待 paused 快照写入 pending_approvals）
         - blocked (tool_guardrails 硬阻断):
             record_tool_pending(PENDING) -> update_tool_state(key, "BLOCKED", result_text=slot.output)
       阶段 2（分级执行：read_only 并发 / 非只读串行）:
         - _exec_slot(slot):
             1) record_tool_pending(ToolExecutionRecord(..., state="PENDING"))
             2) _invoke_tool_with_timeout(...)
                * 若发生未捕获 BaseException（模拟崩溃/SIGKILL）: 直接上抛，WAL 停留在 PENDING！
             3) 即时提交 WAL：update_tool_state(key, "FAILED" if is_error else "SUCCEEDED", result_text=output)
                （关键保障：同轮串行工具 A 完成后工具 B 崩溃时，A 已落盘 SUCCEEDED，绝不误判 UNCERTAIN！）
       阶段 3（后置治理与按原序 0..N-1 回写）:
         - 对已执行槽位运行 tool_output_guardrails -> after_tool（含脱敏/Offload）
         - 若最终 output != 原始 output 或 extract_offload_ref_id(output) 非空:
             update_tool_state(key, "FAILED" if is_error else "SUCCEEDED",
                               result_text=final_output, offload_ref_id=ref_id)
         - snapshot.messages.append(Message(role="tool", ...))

  15. 状态转移与检查点落盘（先同步 snapshot.last_compact_turn = ctx.last_compact_turn）:
       - _NextStepRunAgain / _NextStepHandoff / output_validation_retry:
           await save_snapshot(snapshot)                    # ★ 检查点 2：Post-turn Checkpoint
       - _NextStepPaused / _NextStepFinalOutput(completed|tripped) / _NextStepHandoffLimitReached /
         input_guardrail(tripped) / cancel_event(cancelled) / max_turns(failed) /
         受控异常(TokenBudgetExceeded / DoomLoopDetected / GuardrailTripwireTriggered / CancelledError):
           await save_snapshot(snapshot)                    # ★ 检查点 3：Paused / Terminal Checkpoint
       - 注意：对未捕获的突发 BaseException（非 CancelledError，如模拟崩溃），严禁覆写 status 或保存 failed 快照，
         确保数据库忠实保留 Pre-tool Checkpoint(status="running") + PENDING WAL 记录供崩溃续跑！
```

### 4.2 统一 `Runner.resume()` 三分支状态机

```
Runner.resume(agent, run_id, *, resolutions=None, user_input=None, config=None,
              cancel_event=None, user_context=None, agent_registry=None):
  1. 前置校验（Fail-Fast，零 DB 写入）:
       - self._session_store is None -> raise UserError
       - snapshot = await self._session_store.load_latest_snapshot(run_id)
       - snapshot is None -> raise UserError
       - active_agent = resolve_active_agent(agent, snapshot.active_agent, agent_registry)
       - active_agent is None -> raise UserError
       - 若 snapshot.status in ("tripped", "cancelled", "failed") -> raise UserError

  2. 分支 A（正常多轮续聊）：snapshot.status == "completed"
       - 沿用 _validate_resume_request 校验（要求非空 user_input 且无 resolutions）
       - 追加 Message(role="user", content=user_input)，置 status="running"、清空 termination_reason 与 final_output_parsed
       - 保留原 run_id、累计 token、last_compact_turn、working_state、active_agent 与完整历史
       - await save_snapshot(snapshot)
       - 进入 _execute_loop(active_agent, snapshot, ..., initial_run_input_guardrails=True)

  3. 分支 B（HITL / UNCERTAIN 人工裁决恢复）：snapshot.status == "paused"
       - 沿用 _validate_resume_request 校验（要求非空 resolutions、execution_key 合法无重复、无 user_input）
       - 加载 turn_records = await session_store.list_turn_tool_records(run_id, snapshot.turn_count)
       - 按 snapshot.pending_approvals 原序处理命中的每项 (pending, resolution):
           * decision == "approve":
               - 若 WAL 已为 SUCCEEDED/FAILED/BLOCKED（上次 resume 写完 WAL 后崩溃）：直接回放 result_text，不重跑！
               - 否则：先 record_tool_pending(state="PENDING") -> 执行工具 -> 即时 update_tool_state(SUCCEEDED/FAILED)
                 -> tool_output_guardrails -> after_tool -> 按需回写最终脱敏/卸载 result_text 与 offload_ref_id
                 -> 追加 role="tool" 消息
           * decision == "reject":
               - 若 WAL 无记录则先 record_tool_pending -> update_tool_state(key, "BLOCKED", result_text=output)
               - 追加 role="tool" 拒绝消息
           * decision == "provide_result":
               - 若 WAL 无记录则先 record_tool_pending -> update_tool_state(key, "SUCCEEDED", result_text=output)
               - 追加 role="tool" 人工结果消息
       - 从 snapshot.pending_approvals 移除已结清项
       - 若仍有未裁决项：保持 status="paused" -> await save_snapshot(snapshot) -> 返回 snapshot
       - 若全部结清：置 status="running"、termination_reason="" -> await save_snapshot(snapshot)
         -> 进入 _execute_loop(active_agent, snapshot, ..., initial_run_input_guardrails=False)

  4. 分支 C（崩溃中段续跑）：snapshot.status == "running"
       - 前置校验：resolutions 与 user_input 均必须为 None，否则立即抛 UserError
       - unpaired = find_unpaired_assistant_turn(snapshot.messages)
       - 若 unpaired is None（崩溃发生在模型流中或 Post-turn 之后）：
           直接进入 _execute_loop(active_agent, snapshot, ..., initial_run_input_guardrails=False)
       - 若 unpaired = (assistant_msg, already_paired_ids)：
           1) 发射 Trace "wal_recovery_start"
           2) turn_records = await session_store.list_turn_tool_records(run_id, snapshot.turn_count)
           3) plan = plan_crashed_turn_recovery(snapshot, active_agent, turn_records, config,
                                                assistant_message=assistant_msg,
                                                already_paired_ids=already_paired_ids)
           4) 对 plan.actions 中的普通工具按动作分类处置：
                - already_in_messages: 跳过
                - replay_wal: 不执行！取 replay_text，发射 Trace "wal_tool_replayed"
                - rerun: 经 before_tool -> tool_guardrails -> 分级执行（read_only 并发/非只读串行，
                  执行前 record_tool_pending(PENDING)，完成后即时 update_tool_state）->
                  tool_output_guardrails -> after_tool；发射 Trace "wal_tool_retried"
                - uncertain_pause:
                    * 原子更新 WAL：await session_store.update_tool_state(key, "UNCERTAIN")
                    * 发射 Trace "wal_tool_uncertain" (policy="pause")
                    * 收集 PendingApproval(..., kind="uncertain_recovery", reason=format_uncertain_pause_reason(...))
                - uncertain_inspect:
                    * warning = format_uncertain_inspect_warning(call, key)
                    * 原子更新 WAL：await session_store.update_tool_state(key, "UNCERTAIN", result_text=warning)
                    * 发射 Trace "wal_tool_uncertain" (policy="inspect")
                    * 槽位文本置为 warning（不执行工具）
                - defer_after_uncertain:
                    * 若 policy == "pause"：收集 PendingApproval(..., kind="approval", reason="Deferred due to prior uncertain non-idempotent tool...")
                    * 若 policy == "inspect"：槽位文本置为 format_deferred_after_uncertain_warning(call)
                - unknown: 回填未注册工具错误文本
           5) 严格按 0..N-1 原序将已产出的 role="tool" 消息追加至 snapshot.messages
           6) 分支收口：
                - 若收集到任意 pending_approvals（来自 uncertain_pause / defer_after_uncertain / rerun 触发审批）：
                    * 对同轮 handoff 动作回填 "Handoff deferred..." 维护 tool_call_id 完整配对
                    * snapshot.pending_approvals.extend(pending)
                    * snapshot.status = "paused"
                    * snapshot.termination_reason = (
                        f"uncertain_recovery:{','.join(p.tool_name for p in pending)}"
                        if any(p.kind == "uncertain_recovery" for p in pending)
                        else f"pending_approval:{','.join(p.tool_name for p in pending)}"
                      )
                    * await save_snapshot(snapshot)
                    * 发射 paused Trace / StreamEvent 与 run_end，cleanup_run 后返回 snapshot
                - 若存在 handoff 动作且无挂起：
                    * 按常规逻辑执行 Handoff（校验 max_handoffs、更新 active_agent 与 handoff_count）
                    * await save_snapshot(snapshot)
                    * 进入 _execute_loop(new_agent, snapshot, ...,
                                         initial_run_input_guardrails=config.run_handoff_input_guardrails)
                - 否则（本轮工具全部补齐）：
                    * await save_snapshot(snapshot)
                    * 进入 _execute_loop(active_agent, snapshot, ..., initial_run_input_guardrails=False)
```

### 4.3 `examples/06_wal_resume_and_eval.py` 演示契约

- 命令行接口：
  - 默认（或显式 `--offline`）：100% 离线零 API Key 一键运行，退出码 `0`；
  - `--online`：通过 `create_online_provider_from_env()` 读取 `.env` 执行真实端点 Eval 回归；
  - `--report-dir <dir>`：可选将 Eval 报告导出为 `eval_report.json` 与 `eval_report.md`。
- 输出内容依次包含：
  1. **演示 1（WAL 崩溃恢复 — `pause` 策略）**：模拟 `non_idempotent` 扣款工具崩溃 -> 新建 `SqliteSessionStore` 与 `Runner` -> 展示只读工具 WAL 回放（零重跑）、非幂等工具置 `UNCERTAIN` 并 `paused` -> 人工 `provide_result` 结清完成；
  2. **演示 2（WAL 崩溃恢复 — `inspect` 策略）**：同一崩溃场景以 `inspect` 策略恢复 -> 展示不重放扣款、注入警告消息、模型先查账再收口；
  3. **演示 3（跨实例正常多轮续聊）**：基于已 `completed` 的 `run_id` 追加 `user_input` 继续对话并打印累计 Token 与轮次；
  4. **演示 4（完整 6 场景 Eval 回归套件）**：运行 `build_default_eval_suite()` 并完整打印 Markdown 指标汇总报告。

---

## 5. 边界条件、错误兜底与并发/取消要求

| 边界场景 | 预期行为与兜底策略 |
| :--- | :--- |
| 并发 `read_only` 工具同时写 WAL（或并发多 Run 共享同一 `SqliteSessionStore`） | 全部 DB 读写经单实例 `asyncio.Lock` 串行化 + `asyncio.to_thread` 执行，且启用 `WAL` + `busy_timeout=5000`，彻底杜绝 `database is locked` 与跨线程异常，不阻塞事件循环 |
| 同轮串行工具 `[tool_A, tool_B]` 中 `tool_B` 崩溃 | `tool_A` 在阶段 2 完成后已即时提交 `SUCCEEDED` 至 WAL，重启后 `tool_A` 直接回放绝不重跑，仅 `tool_B` 标记 `UNCERTAIN` |
| `tool_calls[].extra_content`（如 Gemini `thought_signature`）与 `Message.metadata["reasoning_content"]` 跨崩溃恢复 | `serialize_snapshot` / `deserialize_snapshot` 全字段原样往返保留，重启后续轮回传厂商 API 零校验报错 |
| 崩溃发生于 `approve` 执行已批准非幂等工具之后、保存快照之前 | Branch B 处理 `approve` 前先查 WAL，若已为 `SUCCEEDED`/`FAILED`/`BLOCKED` 直接回放 `result_text`，防止二次执行 |
| `asyncio.CancelledError` 发生于运行中或恢复中 | 绝不吞掉取消异常；在 `except asyncio.CancelledError:` 中通过 `asyncio.shield` 尽力持久化 `"cancelled"` 终态（DB 异常不掩盖原 `CancelledError`）后原样向上传播 |
| 突发未捕获 `BaseException`（模拟进程崩溃） | 不覆盖 `snapshot.status`、不落盘 `"failed"` 快照，保留 Pre-tool Checkpoint 与 `PENDING` WAL 供崩溃续跑；外层 `finally` 仍可靠执行 `middleware_chain.cleanup_run(run_id)` 零泄漏 |
| 已关闭的 `SqliteSessionStore` 再次读写或重复调用 `aclose()` | 重复 `aclose()` 幂等成功；已关闭后调用任何读写方法立即抛 `SessionStoreError` |
| Windows 平台临时 SQLite 文件清理 | `aclose()` / `async with` 同步释放连接句柄，确保 `-wal` / `-shm` / `.db` 文件立即可删除无 `WinError 32` |
| `Runner.resume()` 传入未知 `run_id`、缺失 `session_store`、终态（`tripped`/`cancelled`/`failed`）或非法 `resolutions`/`user_input` | 全部在无副作用阶段 Fail-Fast 抛出 `UserError`，不污染 SQLite 快照与 WAL 账本 |
| 离线 Eval 中 Mock 故意伪造 `prompt_cache_hit_tokens=999999` 但 System Prompt 动态变化 | `compute_prefix_match_metrics` 仅按真实序列化请求前缀计算，`prefix_match_ratio` 必然骤降且 `system_prefix_stable=False`，彻底杜绝循环论证 |
| 单个 Eval 场景内部抛出未预期异常 | `EvalRunner.run_suite` 捕获异常记为 `passed=False`（记录错误详情），不中断其余场景回归与报告生成；`asyncio.CancelledError` 照常向上传播 |

---

## 6. 可测验收清单（AC1–AC6）

> 全部单元测试必须 100% 离线、确定性通过（零外网、零 API Key 依赖）。

- **AC1（`SqliteSessionStore` 协议兼容、PRAGMA 配置、无损往返、并发安全与关闭卫生）**
  - 验证 `SqliteSessionStore` 满足冻结的 `SessionStore` Protocol；磁盘库初始化后查询 `PRAGMA journal_mode` 为 `"wal"`、`PRAGMA busy_timeout == 5000`、`PRAGMA foreign_keys == 1`；
  - 验证 `RunSnapshot` 全 18 字段无损往返持久化（包含 `tool_calls[].extra_content`、`metadata["reasoning_content"]`、`last_compact_turn`、`final_output_parsed`、`pending_approvals`、`working_state`、`sandbox_workspace_dir`、`sandbox_container_id`），以及 `load_latest_snapshot` 严格按 `(run_id, turn_count, seq)` 取最新快照；
  - 验证 `record_tool_pending`、`update_tool_state`（含缺失 key 抛 `SessionStoreError`）、`list_turn_tool_records`、`load_tool_record`、`list_run_tool_records` 完整行为；
  - 验证 `asyncio.gather` 下 20+ 并发快照与 WAL 读写零 `database is locked`、零跨线程报错且事件循环保持响应；
  - 验证 `aclose()` 幂等、已关闭后再访问抛 `SessionStoreError`，以及 `async with` 退出后在 Windows 环境下可立即删除数据库文件。

- **AC2（步级双检查点落盘与即时工具级 WAL）**
  - 验证 `Runner(..., session_store=store)` 执行含工具调用的正常 Run 后，`list_snapshots(run_id)` 按序包含 Pre-tool checkpoint（尾部为未配对 `assistant(tool_calls)`，且携带 `extra_content` / `reasoning_content`）、Post-turn checkpoint 与 Terminal checkpoint；
  - 验证普通工具执行记 `PENDING -> SUCCEEDED` / `FAILED`，`tool_guardrails` 硬阻断记 `BLOCKED`，触发 `OffloadMiddleware` 时 WAL 同步记录脱敏/卸载后的 `result_text` 与 `offload_ref_id`；
  - 验证同轮串行工具 `[tool_A, tool_B]` 在 `tool_B` 崩溃时，`tool_A` 已在 SQLite 中落盘 `SUCCEEDED`、`tool_B` 为 `PENDING`；
  - 验证 `session_store=None` 时既有 Step 1–Step 5 行为 100% 零回归。

- **AC3（崩溃中段续跑：已成回放 + 幂等补跑 + 非幂等防重放双策略 `pause` / `inspect`）**
  - 模拟工具执行期间突发崩溃并**销毁原 `SqliteSessionStore` 与 `Runner` 后重建全新实例**指向同一 SQLite 文件：
  - 验证已 `SUCCEEDED` / `FAILED` / `BLOCKED` 工具直接回放 `result_text`（真实 handler 零重复调用）；
  - 验证 `PENDING` 或无 WAL 记录的 `idempotent` 工具安全补跑并更新 WAL 为 `SUCCEEDED`；
  - 验证 `PENDING` 且 `non_idempotent` 工具**绝不重放**，WAL 原子更新为 `UNCERTAIN`：
    - `resume_uncertain_policy="pause"`：生成 `PendingApproval(kind="uncertain_recovery")`，置 `status="paused"` 落盘返回；后续经 `resume(..., resolutions=[...])` 分别验证 `provide_result`（记 `SUCCEEDED`）、`reject`（记 `BLOCKED`）与 `approve`（重跑一次并记 `SUCCEEDED`）全闭环；
    - `resume_uncertain_policy="inspect"`：不重放该工具，注入含禁止盲目重试指令的 `role="tool"` 警告消息，模型先调用只读查验工具后正常完成运行（`status="completed"`）；
  - 验证发生过 Handoff 后的崩溃续跑能通过 `agent_registry` 或 `handoffs` 图 BFS 精准恢复 `active_agent`。

- **AC4（HITL `paused` 持久化恢复与正常多轮续聊 Branch A / Branch B）**
  - **Branch B**：高危工具触发 `paused` 落盘 -> 新建 `Runner` 实例调用 `resume(agent, run_id, resolutions=...)`，验证支持部分分步裁决持久化，且 `approve`/`reject`/`provide_result` 均同步写入 WAL 账本，全部结清后继续循环直至终态落盘；
  - **Branch A**：已 `completed` 会话经新建 `Runner` 实例调用 `resume(agent, run_id, user_input=...)`，验证保留原 `run_id`、历史消息、累计 Token、`last_compact_turn`、`working_state` 与 Handoff 后的 `active_agent`，触发新输入护栏并将最新终态写回 SQLite；
  - 验证缺失 `session_store`、未知 `run_id`、终态快照或非法参数组合均 Fail-Fast 抛 `UserError` 且不脏写存储。

- **AC5（轻量 Eval 回归套件、真实前缀稳定率反证测试与报告导出）**
  - **反循环论证专项测试**：构造 Mock 返回 `prompt_cache_hit_tokens=999999`，同时对比「静态不可变 System Prompt」与「每轮注入动态时间戳的 System Prompt」，断言后者 `prefix_match_ratio` 显著低于前者且 `system_prefix_stable is False`；
  - 运行 `EvalRunner(mode="offline").run_suite(build_default_eval_suite())`，断言 6 个内置场景全部通过（`task_success_rate == 1.0`、`guardrail_interception_rate == 1.0`、`avg_prefix_match_ratio > 0.5`、`offload_token_savings_ratio > 0.5`、`wal_recovery_accuracy == 1.0`）；
  - 验证 `export_report_json` 产出合法 JSON、`export_report_markdown` 产出包含核心汇总表与逐场景明细表的 Markdown 文本；验证 `create_online_provider_from_env()` 在环境变量缺失时抛出清晰 `UserError`。

- **AC6（端到端离线演示与质量门禁）**
  - 在零 API Key 环境下运行 `python examples/06_wal_resume_and_eval.py --offline`，退出码为 `0`，输出清晰展示 WAL `pause` / `inspect` 双策略恢复、多轮续聊与 6 场景 Eval Markdown 指标报告；
  - 全量执行 `pytest`、`mypy src`（strict）与 `ruff check src tests examples` 全部零错误通过；确认 `pyproject.toml`、`src/core/types.py`、`src/core/protocols.py`、`src/core/exceptions.py`、`src/core/trace.py` 零改动。
