"""基于标准库 sqlite3 的会话快照与工具执行预写日志（WAL）持久化模块。

架构位置与上下游关系：
  - 实现 `src/core/protocols.py` 冻结的 `SessionStore` Protocol，零新增第三方依赖（仅用标准库 `sqlite3`）。
  - 上游供 `Runner` 在双检查点（Pre-tool / Post-turn / Paused / Terminal）与工具级状态流转时写入状态；
    下游供 `Runner.resume()` / `Runner.resume_streamed()` 及崩溃恢复规划器 `src/governance/recovery.py` 读取最新快照与当轮 WAL 账本。

核心工程不变量：
  1. 并发安全与事件循环非阻塞：单实例维护单连接（`check_same_thread=False`），全部同步 SQLite I/O
     严格经实例级 `asyncio.Lock` 串行化后卸载至 `asyncio.to_thread`，并启用 `PRAGMA journal_mode=WAL`、
     `PRAGMA busy_timeout=5000` 与 `PRAGMA foreign_keys=ON`，彻底杜绝并发工具写入时的 `database is locked`
     与跨线程访问异常。
  2. 全量无损快照往返：`serialize_snapshot` / `deserialize_snapshot` 覆盖 `RunSnapshot` 全部 18 个字段，
     严格保留 `Message.content` 的 `None` 与 `""` 语义、`Message.metadata`（含 `reasoning_content`）以及
     `ToolCall.extra_content`（含 Gemini `thought_signature`）。
  3. Windows 文件句柄卫生：`aclose()` 与 `async with` 退出时可靠关闭底层 SQLite 连接，确保测试与业务
     退出后立即可安全删除 `.db` / `-wal` / `-shm` 文件。
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TypeVar, cast

from src.core.exceptions import AgentRuntimeError
from src.core.types import (
    Message,
    PendingApproval,
    PendingKind,
    RunSnapshot,
    RunStatus,
    ToolCall,
    ToolExecState,
    ToolExecutionRecord,
    ToolIdempotency,
)

# 快照序列化格式版本号，供后续演进向后兼容校验
SNAPSHOT_SCHEMA_VERSION: int = 1

# 合法运行时枚举白名单集合，用于反序列化时严格校验数据完整性
_VALID_RUN_STATUSES: frozenset[str] = frozenset(
    {"running", "paused", "completed", "tripped", "cancelled", "failed"}
)
_VALID_ROLES: frozenset[str] = frozenset({"system", "user", "assistant", "tool"})
_VALID_PENDING_KINDS: frozenset[str] = frozenset({"approval", "uncertain_recovery"})
_VALID_IDEMPOTENCIES: frozenset[str] = frozenset({"idempotent", "non_idempotent"})
_VALID_TOOL_STATES: frozenset[str] = frozenset(
    {"PENDING", "SUCCEEDED", "FAILED", "BLOCKED", "UNCERTAIN"}
)
_VALID_SYNCHRONOUS_MODES: frozenset[str] = frozenset({"NORMAL", "FULL"})

# DDL 语句表：拆分为独立语句以便在同一事务中幂等初始化表与索引
_DDL_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS run_snapshots (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL,
        turn_count INTEGER NOT NULL,
        active_agent TEXT NOT NULL,
        status TEXT NOT NULL,
        snapshot_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_run_snapshots_lookup
        ON run_snapshots (run_id, turn_count DESC, seq DESC)
    """,
    """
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
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_tool_executions_run_turn
        ON tool_executions (run_id, turn_index)
    """,
)

_T = TypeVar("_T")


class SessionStoreError(AgentRuntimeError):
    """SQLite 会话快照或 WAL 工具账本持久化错误（含已关闭连接访问、反序列化损坏与记录缺失）。"""


def _utc_now_iso() -> str:
    """生成 UTC ISO-8601 时间戳字符串。"""
    return datetime.now(UTC).isoformat()


def _serialize_tool_call(call: ToolCall) -> dict[str, Any]:
    """将单条 `ToolCall` 序列化为 JSON 兼容字典，严格保留 `extra_content` 的 `None` 语义。"""
    return {
        "id": call.id,
        "name": call.name,
        "arguments_json": call.arguments_json,
        "arguments": call.arguments,
        "extra_content": call.extra_content,
    }


def _deserialize_tool_call(raw: Any) -> ToolCall:
    """将字典还原为 `ToolCall`，校验必需字段与可选 `extra_content` 类型。"""
    if not isinstance(raw, dict):
        raise SessionStoreError("Invalid tool_call entry in snapshot JSON: expected object.")
    call_id = raw.get("id")
    name = raw.get("name")
    arguments_json = raw.get("arguments_json")
    arguments = raw.get("arguments", {})
    extra_content = raw.get("extra_content")

    if not isinstance(call_id, str) or not isinstance(name, str) or not isinstance(arguments_json, str):
        raise SessionStoreError("Missing or invalid required fields in serialized ToolCall.")
    if not isinstance(arguments, dict):
        raise SessionStoreError("Invalid ToolCall.arguments in snapshot JSON: expected object.")
    if extra_content is not None and not isinstance(extra_content, dict):
        raise SessionStoreError("Invalid ToolCall.extra_content in snapshot JSON: expected object or null.")

    return ToolCall(
        id=call_id,
        name=name,
        arguments_json=arguments_json,
        arguments=dict(arguments),
        extra_content=dict(extra_content) if extra_content is not None else None,
    )


def _serialize_message(msg: Message) -> dict[str, Any]:
    """将单条 `Message` 序列化为 JSON 兼容字典，区分 `content=None` 与 `content=""`。"""
    return {
        "role": msg.role,
        "content": msg.content,
        "name": msg.name,
        "tool_call_id": msg.tool_call_id,
        "tool_calls": [_serialize_tool_call(tc) for tc in msg.tool_calls],
        "metadata": msg.metadata,
    }


def _deserialize_message(raw: Any) -> Message:
    """将字典还原为 `Message`，严格还原 `content`、`tool_calls` 与 `metadata`。"""
    if not isinstance(raw, dict):
        raise SessionStoreError("Invalid message entry in snapshot JSON: expected object.")

    role = raw.get("role")
    if not isinstance(role, str) or role not in _VALID_ROLES:
        raise SessionStoreError(f"Invalid message role in snapshot JSON: {role!r}.")

    content = raw.get("content")
    if content is not None and not isinstance(content, str):
        raise SessionStoreError("Invalid Message.content in snapshot JSON: expected string or null.")

    name = raw.get("name")
    if name is not None and not isinstance(name, str):
        raise SessionStoreError("Invalid Message.name in snapshot JSON: expected string or null.")

    tool_call_id = raw.get("tool_call_id")
    if tool_call_id is not None and not isinstance(tool_call_id, str):
        raise SessionStoreError("Invalid Message.tool_call_id in snapshot JSON: expected string or null.")

    raw_tool_calls = raw.get("tool_calls", [])
    if not isinstance(raw_tool_calls, list):
        raise SessionStoreError("Invalid Message.tool_calls in snapshot JSON: expected list.")
    tool_calls = [_deserialize_tool_call(item) for item in raw_tool_calls]

    metadata = raw.get("metadata", {})
    if not isinstance(metadata, dict):
        raise SessionStoreError("Invalid Message.metadata in snapshot JSON: expected object.")

    return Message(
        role=cast(Literal["system", "user", "assistant", "tool"], role),
        content=content,
        name=name,
        tool_call_id=tool_call_id,
        tool_calls=tool_calls,
        metadata=dict(metadata),
    )


def _serialize_pending_approval(item: PendingApproval) -> dict[str, Any]:
    """将单条 `PendingApproval` 序列化为 JSON 兼容字典。"""
    return {
        "execution_key": item.execution_key,
        "tool_call_id": item.tool_call_id,
        "tool_name": item.tool_name,
        "arguments_json": item.arguments_json,
        "kind": item.kind,
        "reason": item.reason,
    }


def _deserialize_pending_approval(raw: Any) -> PendingApproval:
    """将字典还原为 `PendingApproval`，校验必需键与 `kind` 枚举值。"""
    if not isinstance(raw, dict):
        raise SessionStoreError("Invalid pending_approval entry in snapshot JSON: expected object.")

    execution_key = raw.get("execution_key")
    tool_call_id = raw.get("tool_call_id")
    tool_name = raw.get("tool_name")
    arguments_json = raw.get("arguments_json")
    kind = raw.get("kind")
    reason = raw.get("reason", "")

    if (
        not isinstance(execution_key, str)
        or not isinstance(tool_call_id, str)
        or not isinstance(tool_name, str)
        or not isinstance(arguments_json, str)
        or not isinstance(reason, str)
    ):
        raise SessionStoreError("Missing or invalid fields in serialized PendingApproval.")
    if not isinstance(kind, str) or kind not in _VALID_PENDING_KINDS:
        raise SessionStoreError(f"Invalid PendingApproval.kind in snapshot JSON: {kind!r}.")

    return PendingApproval(
        execution_key=execution_key,
        tool_call_id=tool_call_id,
        tool_name=tool_name,
        arguments_json=arguments_json,
        kind=cast(PendingKind, kind),
        reason=reason,
    )


def serialize_snapshot(snapshot: RunSnapshot) -> str:
    """将 `RunSnapshot` 全部 18 个字段无损序列化为 UTF-8 JSON 字符串（附带 `schema_version`）。

    Args:
        snapshot: 待持久化的运行状态快照。

    Returns:
        包含全部 18 个快照字段与 `schema_version` 的 JSON 字符串。

    Raises:
        SessionStoreError: 快照内包含不可 JSON 序列化的值时抛出。
    """
    payload: dict[str, Any] = {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "run_id": snapshot.run_id,
        "root_agent": snapshot.root_agent,
        "active_agent": snapshot.active_agent,
        "messages": [_serialize_message(msg) for msg in snapshot.messages],
        "turn_count": snapshot.turn_count,
        "handoff_count": snapshot.handoff_count,
        "subagent_depth": snapshot.subagent_depth,
        "sandbox_workspace_dir": snapshot.sandbox_workspace_dir,
        "sandbox_container_id": snapshot.sandbox_container_id,
        "total_input_tokens": snapshot.total_input_tokens,
        "total_output_tokens": snapshot.total_output_tokens,
        "cached_input_tokens": snapshot.cached_input_tokens,
        "status": snapshot.status,
        "termination_reason": snapshot.termination_reason,
        "last_compact_turn": snapshot.last_compact_turn,
        "final_output_parsed": snapshot.final_output_parsed,
        "pending_approvals": [_serialize_pending_approval(p) for p in snapshot.pending_approvals],
        "working_state": snapshot.working_state,
    }
    try:
        return json.dumps(payload, ensure_ascii=False)
    except (TypeError, ValueError) as exc:
        raise SessionStoreError(f"Failed to serialize RunSnapshot '{snapshot.run_id}': {exc}") from exc


def deserialize_snapshot(raw_json: str) -> RunSnapshot:
    """将持久化的 JSON 字符串无损还原为 `RunSnapshot`。

    Args:
        raw_json: 数据库中存储的快照 JSON 字符串。

    Returns:
        完整还原全部 18 个字段的 `RunSnapshot` 实例。

    Raises:
        SessionStoreError: JSON 损坏、缺少核心必需字段或字段类型非法时抛出。
    """
    try:
        decoded = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise SessionStoreError(f"Corrupted snapshot JSON: {exc}") from exc

    if not isinstance(decoded, dict):
        raise SessionStoreError("Corrupted snapshot JSON: root value must be an object.")

    required_keys = ("run_id", "root_agent", "active_agent", "messages", "status")
    missing = [key for key in required_keys if key not in decoded]
    if missing:
        raise SessionStoreError(f"Corrupted snapshot JSON: missing required keys {missing}.")

    run_id = decoded["run_id"]
    root_agent = decoded["root_agent"]
    active_agent = decoded["active_agent"]
    status = decoded["status"]
    raw_messages = decoded["messages"]

    if (
        not isinstance(run_id, str)
        or not isinstance(root_agent, str)
        or not isinstance(active_agent, str)
    ):
        raise SessionStoreError("Corrupted snapshot JSON: run_id/root_agent/active_agent must be strings.")
    if not isinstance(status, str) or status not in _VALID_RUN_STATUSES:
        raise SessionStoreError(f"Corrupted snapshot JSON: invalid status {status!r}.")
    if not isinstance(raw_messages, list):
        raise SessionStoreError("Corrupted snapshot JSON: messages must be a list.")

    messages = [_deserialize_message(item) for item in raw_messages]

    raw_pending = decoded.get("pending_approvals", [])
    if not isinstance(raw_pending, list):
        raise SessionStoreError("Corrupted snapshot JSON: pending_approvals must be a list.")
    pending_approvals = [_deserialize_pending_approval(item) for item in raw_pending]

    working_state = decoded.get("working_state", {})
    if not isinstance(working_state, dict):
        raise SessionStoreError("Corrupted snapshot JSON: working_state must be an object.")

    sandbox_workspace_dir = decoded.get("sandbox_workspace_dir")
    if sandbox_workspace_dir is not None and not isinstance(sandbox_workspace_dir, str):
        raise SessionStoreError("Corrupted snapshot JSON: sandbox_workspace_dir must be string or null.")

    sandbox_container_id = decoded.get("sandbox_container_id")
    if sandbox_container_id is not None and not isinstance(sandbox_container_id, str):
        raise SessionStoreError("Corrupted snapshot JSON: sandbox_container_id must be string or null.")

    termination_reason = decoded.get("termination_reason", "")
    if not isinstance(termination_reason, str):
        raise SessionStoreError("Corrupted snapshot JSON: termination_reason must be string.")

    def _require_int(key: str, default: int) -> int:
        val = decoded.get(key, default)
        # 显式排除 bool（Python 中 bool 是 int 的子类）
        if isinstance(val, bool) or not isinstance(val, int):
            raise SessionStoreError(f"Corrupted snapshot JSON: '{key}' must be an integer.")
        return val

    return RunSnapshot(
        run_id=run_id,
        root_agent=root_agent,
        active_agent=active_agent,
        messages=messages,
        turn_count=_require_int("turn_count", 0),
        handoff_count=_require_int("handoff_count", 0),
        subagent_depth=_require_int("subagent_depth", 0),
        sandbox_workspace_dir=sandbox_workspace_dir,
        sandbox_container_id=sandbox_container_id,
        total_input_tokens=_require_int("total_input_tokens", 0),
        total_output_tokens=_require_int("total_output_tokens", 0),
        cached_input_tokens=_require_int("cached_input_tokens", 0),
        status=cast(RunStatus, status),
        termination_reason=termination_reason,
        last_compact_turn=_require_int("last_compact_turn", -999),
        final_output_parsed=decoded.get("final_output_parsed"),
        pending_approvals=pending_approvals,
        working_state=dict(working_state),
    )


def _row_to_tool_record(row: sqlite3.Row) -> ToolExecutionRecord:
    """将 `tool_executions` 表查询行转换为 `ToolExecutionRecord` 对象。"""
    idempotency = str(row["idempotency"])
    state = str(row["state"])
    if idempotency not in _VALID_IDEMPOTENCIES:
        raise SessionStoreError(f"Invalid WAL idempotency value in DB: {idempotency!r}.")
    if state not in _VALID_TOOL_STATES:
        raise SessionStoreError(f"Invalid WAL state value in DB: {state!r}.")
    return ToolExecutionRecord(
        execution_key=str(row["execution_key"]),
        run_id=str(row["run_id"]),
        turn_index=int(row["turn_index"]),
        tool_call_id=str(row["tool_call_id"]),
        tool_name=str(row["tool_name"]),
        args_json=str(row["args_json"]),
        idempotency=cast(ToolIdempotency, idempotency),
        state=cast(ToolExecState, state),
        result_text=row["result_text"],
        offload_ref_id=row["offload_ref_id"],
    )


class SqliteSessionStore:
    """基于标准库 `sqlite3` 的会话快照与 WAL 工具账本持久化存储，100% 兼容 `SessionStore` Protocol。

    Attributes:
        _db_path: SQLite 数据库文件路径字符串（或 `":memory:"`）。
        _busy_timeout_ms: SQLite 锁等待超时时间（毫秒）。
        _synchronous: `PRAGMA synchronous` 落盘策略（`"NORMAL"` 或 `"FULL"`）。
        _secure_delete: 是否启用 `PRAGMA secure_delete=ON` 擦除删除/覆写后的旧页残留。
        _executor: 惰性创建的单线程常驻执行器，确保连接全程仅在固定 OS 线程内访问。
        _close_lock: 保护 `aclose()` 幂等关闭流程的异步互斥锁。
        _conn: 惰性打开的底层单连接对象（`check_same_thread=True`）。
        _schema_ready: 当前连接是否已完成幂等建表。
        _closed: 存储实例是否已关闭；关闭后拒绝一切读写操作。
    """

    def __init__(
        self,
        db_path: str | Path,
        *,
        busy_timeout_ms: int = 5_000,
        synchronous: Literal["NORMAL", "FULL"] = "NORMAL",
        secure_delete: bool = True,
    ) -> None:
        """初始化 SQLite 会话持久化存储（延迟至首次读写或 `init_schema()` 打开连接）。

        Args:
            db_path: SQLite 数据库文件路径或 `":memory:"`。
            busy_timeout_ms: SQLite `PRAGMA busy_timeout` 毫秒数（须 `>= 0`）。
            synchronous: `PRAGMA synchronous` 模式，仅允许 `"NORMAL"` 或 `"FULL"`。
            secure_delete: 是否启用 `PRAGMA secure_delete=ON` 擦除已删/覆写页数据（默认 `True`）。

        Raises:
            ValueError: `busy_timeout_ms < 0` 或 `synchronous` 不在允许范围内时抛出。
        """
        if busy_timeout_ms < 0:
            raise ValueError(f"busy_timeout_ms must be >= 0, got {busy_timeout_ms}.")
        if synchronous not in _VALID_SYNCHRONOUS_MODES:
            raise ValueError(f"synchronous must be 'NORMAL' or 'FULL', got {synchronous!r}.")

        self._db_path: str = str(db_path)
        self._busy_timeout_ms: int = busy_timeout_ms
        self._synchronous: Literal["NORMAL", "FULL"] = synchronous
        self._secure_delete: bool = secure_delete
        self._executor: concurrent.futures.ThreadPoolExecutor | None = None
        self._close_lock: asyncio.Lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None
        self._schema_ready: bool = False
        self._closed: bool = False

    @property
    def db_path(self) -> str:
        """返回数据库路径字符串。"""
        return self._db_path

    @property
    def is_closed(self) -> bool:
        """返回存储实例是否已关闭。"""
        return self._closed

    async def __aenter__(self) -> SqliteSessionStore:
        """进入异步上下文时幂等初始化表结构并返回自身；若初始化失败则立即回收连接句柄。"""
        try:
            await self.init_schema()
        except BaseException:
            await self.aclose()
            raise
        return self

    async def __aexit__(self, *_: object) -> None:
        """退出异步上下文时可靠关闭 SQLite 连接（确保 Windows 下释放文件句柄）。"""
        await self.aclose()

    def _get_executor(self) -> concurrent.futures.ThreadPoolExecutor:
        """惰性创建单线程常驻执行器，避免未打开连接的实例残留后台线程。"""
        if self._executor is None:
            self._executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="wal-sqlite",
            )
        return self._executor

    def _close_sync(self) -> None:
        conn = self._conn
        self._conn = None
        self._schema_ready = False
        if conn is not None:
            conn.close()

    async def aclose(self) -> None:
        """幂等排空在途队列、在同一工作线程关闭 SQLite 连接并回收执行器线程。"""
        async with self._close_lock:
            self._closed = True
            executor = self._executor
            self._executor = None
            if executor is None:
                self._conn = None
                self._schema_ready = False
                return
            loop = asyncio.get_running_loop()
            try:
                await asyncio.shield(loop.run_in_executor(executor, self._close_sync))
            finally:
                executor.shutdown(wait=True)

    def _ensure_ready_sync(self, *, force_schema: bool = False) -> sqlite3.Connection:
        """在受锁保护的单线程执行器内惰性打开连接、设置 PRAGMA 并幂等初始化表结构。"""
        if self._conn is None:
            if self._db_path != ":memory:":
                Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                self._db_path,
                timeout=self._busy_timeout_ms / 1000.0,
                check_same_thread=True,
            )
            conn.row_factory = sqlite3.Row
            # 打开连接后立即启用 WAL、锁等待超时、外键约束、同步级别与安全删除
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms};")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.execute(f"PRAGMA synchronous={self._synchronous};")
            if self._secure_delete:
                conn.execute("PRAGMA secure_delete=ON;")
            self._conn = conn

        if force_schema or not self._schema_ready:
            with self._conn:
                for stmt in _DDL_STATEMENTS:
                    self._conn.execute(stmt)
            self._schema_ready = True
        return self._conn

    async def _run_serialized(self, fn: Callable[..., _T], *args: Any) -> _T:
        """将同步 SQLite 操作提交至单线程常驻执行器，从根源消除取消导致的跨线程连接竞态。"""
        if self._closed:
            raise SessionStoreError("SqliteSessionStore is already closed.")
        executor = self._get_executor()
        loop = asyncio.get_running_loop()

        def _worker() -> _T:
            # 二次检查：防止外层取消后排队中的任务在 aclose() 置位后仍触碰连接
            if self._closed:
                raise SessionStoreError("SqliteSessionStore is already closed.")
            return fn(*args)

        try:
            return await loop.run_in_executor(executor, _worker)
        except SessionStoreError:
            raise
        except sqlite3.Error as exc:
            raise SessionStoreError(f"SQLite operation failed: {exc}") from exc

    # ---- SessionStore Protocol 必需方法 ----

    def _init_schema_sync(self) -> None:
        self._ensure_ready_sync(force_schema=True)

    async def init_schema(self) -> None:
        """幂等初始化 `run_snapshots` 与 `tool_executions` 表及索引。"""
        await self._run_serialized(self._init_schema_sync)

    def _save_snapshot_sync(self, snapshot: RunSnapshot) -> None:
        conn = self._ensure_ready_sync()
        raw_json = serialize_snapshot(snapshot)
        created_at = _utc_now_iso()
        with conn:
            conn.execute(
                """
                INSERT INTO run_snapshots (
                    run_id, turn_count, active_agent, status, snapshot_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot.run_id,
                    snapshot.turn_count,
                    snapshot.active_agent,
                    snapshot.status,
                    raw_json,
                    created_at,
                ),
            )

    async def save_snapshot(self, snapshot: RunSnapshot) -> None:
        """将当前 `RunSnapshot` 追加持久化为一条不可变检查点记录。"""
        await self._run_serialized(self._save_snapshot_sync, snapshot)

    def _load_latest_snapshot_sync(self, run_id: str) -> RunSnapshot | None:
        conn = self._ensure_ready_sync()
        row = conn.execute(
            """
            SELECT snapshot_json
            FROM run_snapshots
            WHERE run_id = ?
            ORDER BY turn_count DESC, seq DESC
            LIMIT 1
            """,
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        return deserialize_snapshot(str(row["snapshot_json"]))

    async def load_latest_snapshot(self, run_id: str) -> RunSnapshot | None:
        """按 `(turn_count DESC, seq DESC)` 加载指定 `run_id` 的最新快照；无记录返回 `None`。"""
        return await self._run_serialized(self._load_latest_snapshot_sync, run_id)

    def _record_tool_pending_sync(self, record: ToolExecutionRecord) -> None:
        conn = self._ensure_ready_sync()
        now = _utc_now_iso()
        with conn:
            conn.execute(
                """
                INSERT INTO tool_executions (
                    execution_key, run_id, turn_index, tool_call_id, tool_name,
                    args_json, idempotency, state, result_text, offload_ref_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(execution_key) DO UPDATE SET
                    run_id = excluded.run_id,
                    turn_index = excluded.turn_index,
                    tool_call_id = excluded.tool_call_id,
                    tool_name = excluded.tool_name,
                    args_json = excluded.args_json,
                    idempotency = excluded.idempotency,
                    state = excluded.state,
                    result_text = excluded.result_text,
                    offload_ref_id = excluded.offload_ref_id,
                    updated_at = excluded.updated_at
                """,
                (
                    record.execution_key,
                    record.run_id,
                    record.turn_index,
                    record.tool_call_id,
                    record.tool_name,
                    record.args_json,
                    record.idempotency,
                    record.state,
                    record.result_text,
                    record.offload_ref_id,
                    now,
                    now,
                ),
            )

    async def record_tool_pending(self, record: ToolExecutionRecord) -> None:
        """在工具执行前以 Upsert 方式写入（或重置为）WAL 记录。"""
        await self._run_serialized(self._record_tool_pending_sync, record)

    def _try_claim_tool_pending_sync(
        self,
        record: ToolExecutionRecord,
        allow_overwrite_states: tuple[ToolExecState, ...],
    ) -> bool:
        conn = self._ensure_ready_sync()
        now = _utc_now_iso()
        with conn:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO tool_executions (
                    execution_key, run_id, turn_index, tool_call_id, tool_name,
                    args_json, idempotency, state, result_text, offload_ref_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.execution_key,
                    record.run_id,
                    record.turn_index,
                    record.tool_call_id,
                    record.tool_name,
                    record.args_json,
                    record.idempotency,
                    record.state,
                    record.result_text,
                    record.offload_ref_id,
                    now,
                    now,
                ),
            )
            if cursor.rowcount == 1:
                return True
            if not allow_overwrite_states:
                return False
            placeholders = ", ".join("?" for _ in allow_overwrite_states)
            upd = conn.execute(
                f"""
                UPDATE tool_executions
                SET run_id = ?,
                    turn_index = ?,
                    tool_call_id = ?,
                    tool_name = ?,
                    args_json = ?,
                    idempotency = ?,
                    state = ?,
                    result_text = ?,
                    offload_ref_id = ?,
                    updated_at = ?
                WHERE execution_key = ? AND state IN ({placeholders})
                """,
                (
                    record.run_id,
                    record.turn_index,
                    record.tool_call_id,
                    record.tool_name,
                    record.args_json,
                    record.idempotency,
                    record.state,
                    record.result_text,
                    record.offload_ref_id,
                    now,
                    record.execution_key,
                    *allow_overwrite_states,
                ),
            )
            return upd.rowcount == 1

    async def try_claim_tool_pending(
        self,
        record: ToolExecutionRecord,
        *,
        allow_overwrite_states: tuple[ToolExecState, ...] = ("UNCERTAIN",),
    ) -> bool:
        """原子条件抢占 WAL 工具执行权（首次写入或仅覆盖指定来源状态）。

        Returns:
            `True` 表示当前调用方成功抢占执行权；`False` 表示记录已被其他并发请求抢占或已进入终态。
        """
        return await self._run_serialized(
            self._try_claim_tool_pending_sync,
            record,
            allow_overwrite_states,
        )

    def _update_tool_state_sync(
        self,
        execution_key: str,
        state: ToolExecState,
        result_text: str | None,
        offload_ref_id: str | None,
    ) -> None:
        conn = self._ensure_ready_sync()
        now = _utc_now_iso()
        with conn:
            cursor = conn.execute(
                """
                UPDATE tool_executions
                SET state = ?,
                    result_text = COALESCE(?, result_text),
                    offload_ref_id = COALESCE(?, offload_ref_id),
                    updated_at = ?
                WHERE execution_key = ?
                """,
                (state, result_text, offload_ref_id, now, execution_key),
            )
            if cursor.rowcount == 0:
                raise SessionStoreError(f"Tool execution record not found: '{execution_key}'.")

    async def update_tool_state(
        self,
        execution_key: str,
        state: ToolExecState,
        *,
        result_text: str | None = None,
        offload_ref_id: str | None = None,
    ) -> None:
        """原子更新指定 `execution_key` 的 WAL 状态与可选输出/卸载引用。

        Args:
            execution_key: 工具执行唯一主键 `"{run_id}:{turn_index}:{tool_call_id}"`。
            state: 目标 WAL 状态（`PENDING` / `SUCCEEDED` / `FAILED` / `BLOCKED` / `UNCERTAIN`）。
            result_text: 非 `None` 时覆写持久化的工具输出正文；为 `None` 时保留原值。
            offload_ref_id: 非 `None` 时覆写关联的 Offload 引用 ID；为 `None` 时保留原值。

        Raises:
            SessionStoreError: 目标 `execution_key` 不存在、状态非法或连接已关闭时抛出。
        """
        await self._run_serialized(
            self._update_tool_state_sync,
            execution_key,
            state,
            result_text,
            offload_ref_id,
        )

    def _list_turn_tool_records_sync(
        self,
        run_id: str,
        turn_index: int,
    ) -> list[ToolExecutionRecord]:
        conn = self._ensure_ready_sync()
        rows = conn.execute(
            """
            SELECT execution_key, run_id, turn_index, tool_call_id, tool_name,
                   args_json, idempotency, state, result_text, offload_ref_id
            FROM tool_executions
            WHERE run_id = ? AND turn_index = ?
            ORDER BY rowid ASC
            """,
            (run_id, turn_index),
        ).fetchall()
        return [_row_to_tool_record(row) for row in rows]

    async def list_turn_tool_records(
        self,
        run_id: str,
        turn_index: int,
    ) -> list[ToolExecutionRecord]:
        """按插入顺序返回指定运行在指定轮次的全部 WAL 工具执行记录。"""
        return await self._run_serialized(self._list_turn_tool_records_sync, run_id, turn_index)

    # ---- 扩展只读查询辅助方法 ----

    def _load_tool_record_sync(self, execution_key: str) -> ToolExecutionRecord | None:
        conn = self._ensure_ready_sync()
        row = conn.execute(
            """
            SELECT execution_key, run_id, turn_index, tool_call_id, tool_name,
                   args_json, idempotency, state, result_text, offload_ref_id
            FROM tool_executions
            WHERE execution_key = ?
            """,
            (execution_key,),
        ).fetchone()
        return _row_to_tool_record(row) if row is not None else None

    async def load_tool_record(self, execution_key: str) -> ToolExecutionRecord | None:
        """按主键查询单条 WAL 工具执行记录；不存在返回 `None`。"""
        return await self._run_serialized(self._load_tool_record_sync, execution_key)

    def _list_run_tool_records_sync(self, run_id: str) -> list[ToolExecutionRecord]:
        conn = self._ensure_ready_sync()
        rows = conn.execute(
            """
            SELECT execution_key, run_id, turn_index, tool_call_id, tool_name,
                   args_json, idempotency, state, result_text, offload_ref_id
            FROM tool_executions
            WHERE run_id = ?
            ORDER BY turn_index ASC, rowid ASC
            """,
            (run_id,),
        ).fetchall()
        return [_row_to_tool_record(row) for row in rows]

    async def list_run_tool_records(self, run_id: str) -> list[ToolExecutionRecord]:
        """按 `(turn_index ASC, rowid ASC)` 返回指定 `run_id` 的全部 WAL 工具执行记录。"""
        return await self._run_serialized(self._list_run_tool_records_sync, run_id)

    def _list_snapshots_sync(self, run_id: str) -> list[RunSnapshot]:
        conn = self._ensure_ready_sync()
        rows = conn.execute(
            """
            SELECT snapshot_json
            FROM run_snapshots
            WHERE run_id = ?
            ORDER BY seq ASC
            """,
            (run_id,),
        ).fetchall()
        return [deserialize_snapshot(str(row["snapshot_json"])) for row in rows]

    async def list_snapshots(self, run_id: str) -> list[RunSnapshot]:
        """按落盘顺序（`seq ASC`）返回指定 `run_id` 的全部历史检查点快照。"""
        return await self._run_serialized(self._list_snapshots_sync, run_id)

    def _prune_snapshots_sync(self, run_id: str, keep_latest: int) -> int:
        conn = self._ensure_ready_sync()
        with conn:
            cursor = conn.execute(
                """
                DELETE FROM run_snapshots
                WHERE run_id = ?
                  AND seq NOT IN (
                      SELECT seq
                      FROM run_snapshots
                      WHERE run_id = ?
                      ORDER BY turn_count DESC, seq DESC
                      LIMIT ?
                  )
                """,
                (run_id, run_id, keep_latest),
            )
            return int(cursor.rowcount or 0)

    async def prune_snapshots(self, run_id: str, *, keep_latest: int = 1) -> int:
        """按 `(turn_count DESC, seq DESC)` 裁剪旧检查点快照，仅保留最新 `keep_latest` 条。"""
        if keep_latest < 1:
            raise ValueError(f"keep_latest must be >= 1, got {keep_latest}.")
        return await self._run_serialized(self._prune_snapshots_sync, run_id, keep_latest)
