"""轻量离线/在线 Eval 回归套件核心数据结构与报告序列化定义。

架构位置与上下游关系：
  - 为 `src/evals/runner.py`（评测驱动器与 `RecordingModelProvider`）和 `src/evals/suites.py`
    （内置 6 场景回归套件）提供统一的不可变结果与汇总契约。
  - 仅依赖标准库与 `src/core/protocols.py`，保持零第三方依赖与完整 JSON/Markdown 报告导出能力。
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from src.core.protocols import ModelProvider

# 评测执行模式：offline 零密钥确定性回归，online 通过 .env 连接真实端点
EvalMode = Literal["offline", "online"]

# 内置六大核心工程能力回归类别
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
    """`RecordingModelProvider` 捕获的单次真实发往上游模型的请求快照。

    Attributes:
        call_index: 本次运行中从 0 递增的模型调用序号。
        model: 请求指定的模型名称。
        system_content: 首条 `system` 消息正文（不存在时为空串），用于核验系统提示词字节稳定性。
        canonical_prompt: 由真实序列化 `tools` + `messages` 组成的确定性前缀串。
        prompt_chars: `canonical_prompt` 的总字符长度。
    """

    call_index: int
    model: str
    system_content: str
    canonical_prompt: str
    prompt_chars: int


@dataclass(frozen=True)
class EvalCaseResult:
    """单个回归场景的执行结果与专项工程指标明细。

    Attributes:
        name: 用例唯一名称。
        category: 所属回归能力类别。
        passed: 该场景是否全部满足验收断言。
        duration_ms: 场景总耗时（毫秒）。
        details: 人类可读的通过摘要或失败诊断说明。
        prefix_match_ratio: 基于真实序列化请求计算的同 Agent 相邻轮次平均前缀匹配率（不适用时为 `None`）。
        system_prefix_stable: 同 Agent 相邻轮次 `system` 提示词是否字节级恒定（不适用时为 `None`）。
        guardrail_intercepted: 护栏专项用例是否成功熔断且保持外部取消隔离（不适用时为 `None`）。
        offload_raw_tokens: Offload 前原始工具输出 Token 总数。
        offload_saved_tokens: Offload 后净节省 Token 总数。
        wal_recovery_ok: WAL 崩溃恢复专项用例是否满足零重放与双策略验收（不适用时为 `None`）。
        api_cache_hit_rate: 仅在线模式从真实 API usage 采集的缓存命中率；离线模式恒为 `None`。
        metrics: 场景自定义补充指标字典（须可 JSON 序列化）。
    """

    name: str
    category: EvalCategory
    passed: bool
    duration_ms: float
    details: str = ""
    prefix_match_ratio: float | None = None
    system_prefix_stable: bool | None = None
    guardrail_intercepted: bool | None = None
    offload_raw_tokens: int = 0
    offload_saved_tokens: int = 0
    wal_recovery_ok: bool | None = None
    api_cache_hit_rate: float | None = None
    metrics: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class EvalSuiteSummary:
    """评测套件五大核心汇总指标。

    Attributes:
        total_cases: 套件总用例数。
        passed_cases: 通过用例数。
        task_success_rate: 任务成功率（`passed_cases / total_cases`）。
        guardrail_interception_rate: 护栏场景拦截率（无护栏场景时为 `None`）。
        avg_prefix_match_ratio: 有效多轮场景的真实平均前缀稳定率（无有效场景时为 `None`）。
        offload_token_savings_ratio: Offload 净省 Token 占比（无卸载场景时为 `None`）。
        wal_recovery_accuracy: WAL 崩溃恢复正确率（无恢复场景时为 `None`）。
        total_duration_ms: 套件端到端总耗时（毫秒）。
    """

    total_cases: int
    passed_cases: int
    task_success_rate: float
    guardrail_interception_rate: float | None
    avg_prefix_match_ratio: float | None
    offload_token_savings_ratio: float | None
    wal_recovery_accuracy: float | None
    total_duration_ms: float


def _fmt_pct(value: float | None) -> str:
    """将 `[0, 1]` 浮点比率格式化为百分比文本；`None` 渲染为 `"N/A"`。"""
    return f"{value * 100:.2f}%" if value is not None else "N/A"


def _fmt_bool(value: bool | None) -> str:
    """将可选布尔指标格式化为清晰文本；`None` 渲染为 `"N/A"`。"""
    if value is None:
        return "N/A"
    return "Yes" if value else "No"


@dataclass(frozen=True)
class EvalReport:
    """完整回归评测报告，支持 JSON 与 Markdown 一键导出。

    Attributes:
        mode: 评测执行模式（`"offline"` 或 `"online"`）。
        model: 本次评测使用的默认模型名称。
        created_at: 报告生成的 UTC ISO-8601 时间戳。
        summary: 五大核心汇总指标对象。
        results: 按执行顺序排列的逐场景结果元组。
    """

    mode: EvalMode
    model: str
    created_at: str
    summary: EvalSuiteSummary
    results: tuple[EvalCaseResult, ...]

    def to_dict(self) -> dict[str, Any]:
        """转换为纯 JSON 兼容字典结构。"""
        return {
            "mode": self.mode,
            "model": self.model,
            "created_at": self.created_at,
            "summary": asdict(self.summary),
            "results": [asdict(item) for item in self.results],
        }

    def to_json(self, *, indent: int = 2) -> str:
        """导出为 UTF-8 JSON 字符串。"""
        return json.dumps(self.to_dict(), ensure_ascii=False, indent=indent)

    def to_markdown(self) -> str:
        """导出包含核心五指标汇总表与逐场景明细表的 Markdown 报告。"""
        s = self.summary
        lines: list[str] = [
            f"# Open-Agent Eval Regression Report ({self.mode})",
            "",
            f"- **Mode**: `{self.mode}`",
            f"- **Model**: `{self.model}`",
            f"- **Created At**: `{self.created_at}`",
            f"- **Cases Passed**: `{s.passed_cases}/{s.total_cases}` (`{_fmt_pct(s.task_success_rate)}`)",
            f"- **Total Duration**: `{s.total_duration_ms:.2f} ms`",
            "",
            "## Summary Metrics",
            "",
            "| Metric | Value |",
            "| :--- | ---: |",
            f"| Task Success Rate | {_fmt_pct(s.task_success_rate)} |",
            f"| Guardrail Interception Rate | {_fmt_pct(s.guardrail_interception_rate)} |",
            f"| Avg Prefix Match Ratio (Real Serialized) | {_fmt_pct(s.avg_prefix_match_ratio)} |",
            f"| Offload Token Savings Ratio | {_fmt_pct(s.offload_token_savings_ratio)} |",
            f"| WAL Recovery Accuracy | {_fmt_pct(s.wal_recovery_accuracy)} |",
            "",
            "## Per-Case Results",
            "",
            "| Case | Category | Status | Duration (ms) | Prefix Match | System Stable | Details |",
            "| :--- | :--- | :---: | ---: | ---: | :---: | :--- |",
        ]
        for res in self.results:
            status_badge = "PASS" if res.passed else "FAIL"
            safe_details = res.details.replace("|", "\\|").replace("\n", " ")
            lines.append(
                f"| `{res.name}` | `{res.category}` | **{status_badge}** | "
                f"{res.duration_ms:.2f} | {_fmt_pct(res.prefix_match_ratio)} | "
                f"{_fmt_bool(res.system_prefix_stable)} | {safe_details} |"
            )
        return "\n".join(lines)


# 场景执行器签名：接收评测模式、可选在线 Provider 与模型名，返回 EvalCaseResult
EvalCaseFn = Callable[[EvalMode, ModelProvider | None, str], Awaitable[EvalCaseResult]]


@dataclass(frozen=True)
class EvalCase:
    """单个可注册的回归评测用例。

    Attributes:
        name: 用例唯一名称。
        category: 所属能力类别。
        description: 场景验收要点简述。
        run_fn: 异步场景执行函数。
    """

    name: str
    category: EvalCategory
    description: str
    run_fn: EvalCaseFn
