"""上下文治理与 WAL 持久化恢复模块统一公开导出入口。

涵盖四大治理能力：
  1. 大工具输出磁盘卸载与受控切片检索（`src/governance/offload.py`）；
  2. Cache-Aware 高水位带冷却上下文压缩与抗压缩任务状态锚点（`src/governance/compaction.py`）；
  3. 基于标准库 sqlite3 的会话快照与 WAL 工具账本持久化存储（`src/governance/wal_store.py`）；
  4. 无副作用 WAL 崩溃恢复规划器与执行键/Agent 反查辅助工具（`src/governance/recovery.py`）。
"""

from __future__ import annotations

from src.governance.compaction import (
    COMPACTION_SUMMARY_META_KEY,
    CompactionMiddleware,
    ContextTokenEstimate,
    Summarizer,
    build_anchored_summary_message,
    deterministic_rule_summarizer,
    estimate_turn_context_tokens,
    format_working_state_anchor,
    group_messages_atomically,
)
from src.governance.offload import (
    READ_OFFLOAD_SLICE_TOOL_NAME,
    FileOffloadStore,
    OffloadError,
    OffloadMiddleware,
    OffloadNotFoundError,
    OffloadPathError,
    create_offload_tools,
    format_offload_summary,
    validate_offload_id,
)
from src.governance.recovery import (
    ToolRecoveryAction,
    ToolRecoveryKind,
    TurnRecoveryPlan,
    extract_offload_ref_id,
    find_unpaired_assistant_turn,
    format_deferred_after_uncertain_warning,
    format_uncertain_inspect_warning,
    format_uncertain_pause_reason,
    make_execution_key,
    plan_crashed_turn_recovery,
    resolve_active_agent,
)
from src.governance.wal_store import (
    SNAPSHOT_SCHEMA_VERSION,
    SessionStoreError,
    SqliteSessionStore,
    deserialize_snapshot,
    serialize_snapshot,
)

__all__ = [
    "COMPACTION_SUMMARY_META_KEY",
    "READ_OFFLOAD_SLICE_TOOL_NAME",
    "SNAPSHOT_SCHEMA_VERSION",
    "CompactionMiddleware",
    "ContextTokenEstimate",
    "FileOffloadStore",
    "OffloadError",
    "OffloadMiddleware",
    "OffloadNotFoundError",
    "OffloadPathError",
    "SessionStoreError",
    "SqliteSessionStore",
    "Summarizer",
    "ToolRecoveryAction",
    "ToolRecoveryKind",
    "TurnRecoveryPlan",
    "build_anchored_summary_message",
    "create_offload_tools",
    "deserialize_snapshot",
    "deterministic_rule_summarizer",
    "estimate_turn_context_tokens",
    "extract_offload_ref_id",
    "find_unpaired_assistant_turn",
    "format_deferred_after_uncertain_warning",
    "format_offload_summary",
    "format_uncertain_inspect_warning",
    "format_uncertain_pause_reason",
    "format_working_state_anchor",
    "group_messages_atomically",
    "make_execution_key",
    "plan_crashed_turn_recovery",
    "resolve_active_agent",
    "serialize_snapshot",
    "validate_offload_id",
]
