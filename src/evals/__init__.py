"""Step 6 轻量离线/在线 Eval 回归套件统一公开导出入口。

涵盖核心组件：
  1. 评测数据结构与 JSON/Markdown 报告模型（`src/evals/types.py`）；
  2. 真实序列化请求录制器 `RecordingModelProvider`、反循环论证前缀稳定率计算与 `EvalRunner`（`src/evals/runner.py`）；
  3. 内置 6 场景确定性回归套件 `build_default_eval_suite`（`src/evals/suites.py`）。
"""

from __future__ import annotations

from src.evals.runner import (
    EvalRunner,
    RecordingModelProvider,
    common_prefix_len,
    compute_prefix_match_metrics,
    create_online_provider_from_env,
    export_report_json,
    export_report_markdown,
    serialize_request_for_prefix,
)
from src.evals.suites import build_default_eval_suite
from src.evals.types import (
    EvalCase,
    EvalCaseFn,
    EvalCaseResult,
    EvalCategory,
    EvalMode,
    EvalReport,
    EvalSuiteSummary,
    RecordedModelRequest,
)

__all__ = [
    "EvalCase",
    "EvalCaseFn",
    "EvalCaseResult",
    "EvalCategory",
    "EvalMode",
    "EvalReport",
    "EvalRunner",
    "EvalSuiteSummary",
    "RecordedModelRequest",
    "RecordingModelProvider",
    "build_default_eval_suite",
    "common_prefix_len",
    "compute_prefix_match_metrics",
    "create_online_provider_from_env",
    "export_report_json",
    "export_report_markdown",
    "serialize_request_for_prefix",
]
