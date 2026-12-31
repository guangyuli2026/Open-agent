"""轻量评测驱动器、真实请求前缀采集装饰器与报告导出工具。

架构位置与上下游关系：
  - 基于冻结的 `ModelProvider` Protocol 封装透明装饰器 `RecordingModelProvider`，直接复用
    `src/providers/openai_compat._serialize_message` 捕获每轮真实发往上游的序列化请求，
    彻底避免仅靠读取 Mock 写死的 `prompt_cache_hit_tokens` 做循环论证。
  - 上游承接 `src/evals/suites.py` 与外部自定义 `EvalCase` 列表；下游输出 `EvalReport`
    并支持导出为结构化 JSON 与人类可读 Markdown 报告。
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import time
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from dotenv import load_dotenv

from src.core.exceptions import UserError
from src.core.protocols import ModelProvider
from src.core.types import Message, ModelChunk
from src.evals.types import (
    EvalCase,
    EvalCaseResult,
    EvalMode,
    EvalReport,
    EvalSuiteSummary,
    RecordedModelRequest,
)
from src.providers.openai_compat import OpenAICompatibleProvider, _serialize_message


def serialize_request_for_prefix(
    messages: Sequence[Message],
    tools: Sequence[dict[str, Any]],
) -> str:
    """基于真实发往 Provider 的 `tools` 与 `_serialize_message(m)` 生成确定性前缀序列串。

    Args:
        messages: 本轮发送给上游模型的完整消息序列（含动态注入的 `system` 首消息）。
        tools: 本轮发送给上游模型的 OpenAI 格式工具 Schema 序列。

    Returns:
        由 `TOOLS:`（当工具列表非空）与逐条 `MSG:` 按换行拼接而成的规范化前缀串。
    """
    lines: list[str] = []
    if tools:
        lines.append(
            "TOOLS:"
            + json.dumps(list(tools), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        )
    for msg in messages:
        lines.append(
            "MSG:"
            + json.dumps(
                _serialize_message(msg),
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            )
        )
    return "\n".join(lines)


def common_prefix_len(a: str, b: str) -> int:
    """计算两个字符串的逐字符最长公共前缀长度。

    Args:
        a: 前一轮规范化请求串。
        b: 当前轮规范化请求串。

    Returns:
        两字符串从索引 0 开始连续完全一致的字符数。
    """
    limit = min(len(a), len(b))
    idx = 0
    while idx < limit and a[idx] == b[idx]:
        idx += 1
    return idx


def compute_prefix_match_metrics(
    requests: Sequence[RecordedModelRequest],
    *,
    agent_names: Sequence[str] | None = None,
) -> tuple[float | None, bool | None]:
    """计算同 Agent 相邻两轮请求的真实前缀稳定率（`prefix_match_ratio`）与 system 前缀字节稳定标志。

    该计算完全基于真实发往 Provider 的序列化请求串，绝不读取 `TokenUsage.prompt_cache_hit_tokens`，
    因此任何动态系统提示词或工具 Schema 抖动都会立即反映为前缀稳定率骤降。

    Args:
        requests: `RecordingModelProvider` 按调用顺序捕获的请求序列。
        agent_names: 可选与 `requests` 等长的 Agent 名称序列（推荐从 `JsonlTracer` 的 `model_response`
            事件提取）；提供时仅统计同 Agent 相邻轮次，否则按同 `model` 相邻轮次分组。

    Returns:
        二元组 `(prefix_match_ratio, system_prefix_stable)`；不存在有效相邻请求对时返回 `(None, None)`。
    """
    if len(requests) < 2:
        return None, None

    use_agents = agent_names is not None and len(agent_names) == len(requests)
    pair_ratios: list[float] = []
    sys_ok_list: list[bool] = []

    for i in range(1, len(requests)):
        if use_agents and agent_names is not None:
            same_group = agent_names[i] == agent_names[i - 1]
        else:
            same_group = requests[i].model == requests[i - 1].model
        if not same_group:
            continue

        prev_req = requests[i - 1]
        curr_req = requests[i]
        lcp = common_prefix_len(prev_req.canonical_prompt, curr_req.canonical_prompt)
        pair_ratios.append(lcp / max(1, len(curr_req.canonical_prompt)))
        sys_ok_list.append(prev_req.system_content == curr_req.system_content)

    if not pair_ratios:
        return None, None

    avg_ratio = round(sum(pair_ratios) / len(pair_ratios), 4)
    return avg_ratio, all(sys_ok_list)


class RecordingModelProvider:
    """透明 `ModelProvider` 装饰器：记录每次真实请求序列化内容与响应 usage，零侵入适配离线/在线评测。

    Attributes:
        _inner: 被装饰的底层 `ModelProvider` 实例。
        _requests: 按调用顺序追加的真实请求快照列表。
        _total_prompt_tokens: 响应 usage 中累计的 `prompt_tokens`（仅在线观测用）。
        _total_cache_hit_tokens: 响应 usage 中累计的 `prompt_cache_hit_tokens`（仅在线观测用）。
    """

    def __init__(self, inner: ModelProvider) -> None:
        """初始化请求录制装饰器。

        Args:
            inner: 底层任意满足 `ModelProvider` 协议的离线 Mock 或在线客户端。
        """
        self._inner: ModelProvider = inner
        self._requests: list[RecordedModelRequest] = []
        self._total_prompt_tokens: int = 0
        self._total_cache_hit_tokens: int = 0

    @property
    def requests(self) -> tuple[RecordedModelRequest, ...]:
        """返回已捕获的全部真实模型请求快照元组。"""
        return tuple(self._requests)

    @property
    def api_cache_hit_rate(self) -> float | None:
        """返回真实上游 API 上报的累计缓存命中率（无有效 prompt_tokens 时返回 `None`）。"""
        if self._total_prompt_tokens <= 0:
            return None
        return round(self._total_cache_hit_tokens / self._total_prompt_tokens, 4)

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
        max_tokens: int | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """透明转发流式调用，记录序列化请求并在 `finally` 中可靠回收底层流。"""
        system_content = (
            messages[0].content or ""
            if messages and messages[0].role == "system"
            else ""
        )
        canonical_prompt = serialize_request_for_prefix(messages, tools)
        self._requests.append(
            RecordedModelRequest(
                call_index=len(self._requests),
                model=model,
                system_content=system_content,
                canonical_prompt=canonical_prompt,
                prompt_chars=len(canonical_prompt),
            )
        )

        if max_tokens is not None:
            inner_stream = cast(Any, self._inner).stream(
                messages,
                tools,
                model,
                temperature=temperature,
                response_format=response_format,
                max_tokens=max_tokens,
            )
        else:
            inner_stream = self._inner.stream(
                messages,
                tools,
                model,
                temperature=temperature,
                response_format=response_format,
            )
        try:
            async for chunk in inner_stream:
                if chunk.kind == "usage" and chunk.usage is not None:
                    self._total_prompt_tokens += chunk.usage.prompt_tokens
                    self._total_cache_hit_tokens += chunk.usage.prompt_cache_hit_tokens
                yield chunk
        finally:
            aclose = getattr(inner_stream, "aclose", None)
            if callable(aclose):
                maybe_coro = aclose()
                if inspect.isawaitable(maybe_coro):
                    await maybe_coro

    async def aclose(self) -> None:
        """若底层 Provider 暴露 `aclose()`，则透传释放连接池资源。"""
        aclose = getattr(self._inner, "aclose", None)
        if callable(aclose):
            maybe_coro = aclose()
            if inspect.isawaitable(maybe_coro):
                await maybe_coro


def create_online_provider_from_env(
    *,
    dotenv_path: str | Path | None = None,
) -> tuple[ModelProvider, str]:
    """从环境变量（及可选 `.env` 文件）读取 `OPENAI_BASE_URL`、`OPENAI_API_KEY`、`OPENAI_MODEL` 构造在线 Provider。

    Args:
        dotenv_path: 可选显式 `.env` 路径；传入时先以 `override=False` 加载，未传入时直接读取当前进程环境变量，
            避免单元测试通过 `monkeypatch.delenv` 验证缺失报错时被本地 `.env` 意外回填。

    Returns:
        二元组 `(OpenAICompatibleProvider, model_name)`。

    Raises:
        UserError: 缺少必需环境变量 `OPENAI_BASE_URL` 或 `OPENAI_API_KEY` 时抛出。
    """
    if dotenv_path is not None:
        load_dotenv(dotenv_path=dotenv_path, override=False)

    base_url = os.environ.get("OPENAI_BASE_URL", "").strip()
    api_key = os.environ.get("OPENAI_API_KEY", "").strip()
    model = (
        os.environ.get("OPENAI_MODEL", "").strip()
        or os.environ.get("DEFAULT_MODEL", "").strip()
        or "gpt-4o-mini"
    )

    missing: list[str] = []
    if not base_url:
        missing.append("OPENAI_BASE_URL")
    if not api_key:
        missing.append("OPENAI_API_KEY")
    if missing:
        raise UserError(
            f"Missing required environment variable(s) for online eval: {', '.join(missing)}."
        )

    provider = OpenAICompatibleProvider(base_url=base_url, api_key=api_key)
    return provider, model


class EvalRunner:
    """轻量评测驱动器：串行运行套件、单用例异常隔离、汇总五大核心指标并生成报告。

    Attributes:
        _mode: 评测模式（`"offline"` 或 `"online"`）。
        _online_provider: 在线模式下注入的真实 `ModelProvider`（离线模式为 `None`）。
        _model: 评测使用的默认模型名。
    """

    def __init__(
        self,
        *,
        mode: EvalMode = "offline",
        online_provider: ModelProvider | None = None,
        model: str = "gpt-4o-mini",
    ) -> None:
        """初始化评测驱动器。

        Args:
            mode: `"offline"`（零密钥确定性回归）或 `"online"`（真实模型端点回归）。
            online_provider: 当 `mode=="online"` 时必须提供的真实 `ModelProvider`。
            model: 评测默认模型名称。

        Raises:
            UserError: `mode=="online"` 但未提供 `online_provider` 时抛出。
        """
        if mode == "online" and online_provider is None:
            raise UserError("`online_provider` must be provided when EvalRunner mode='online'.")
        self._mode: EvalMode = mode
        self._online_provider: ModelProvider | None = online_provider
        self._model: str = model

    async def run_suite(self, cases: Sequence[EvalCase]) -> EvalReport:
        """按顺序执行全部评测用例，隔离单用例普通异常并汇总五大工程指标。

        Args:
            cases: 待执行的 `EvalCase` 序列。

        Returns:
            包含汇总指标与逐用例结果的不可变 `EvalReport`。

        Raises:
            asyncio.CancelledError: 任务取消信号绝不吞掉，原样向上传播。
        """
        t_suite_start = time.perf_counter()
        results: list[EvalCaseResult] = []

        for case in cases:
            t_case_start = time.perf_counter()
            try:
                res = await case.run_fn(self._mode, self._online_provider, self._model)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                res = EvalCaseResult(
                    name=case.name,
                    category=case.category,
                    passed=False,
                    duration_ms=round((time.perf_counter() - t_case_start) * 1000.0, 2),
                    details=f"Unhandled {type(exc).__name__}: {exc}",
                )
            results.append(res)

        total_cases = len(results)
        passed_cases = sum(1 for r in results if r.passed)
        task_success_rate = round(passed_cases / total_cases, 4) if total_cases > 0 else 0.0

        guardrail_vals = [r.guardrail_intercepted for r in results if r.guardrail_intercepted is not None]
        guardrail_rate = (
            round(sum(1 for v in guardrail_vals if v) / len(guardrail_vals), 4)
            if guardrail_vals
            else None
        )

        prefix_vals = [r.prefix_match_ratio for r in results if r.prefix_match_ratio is not None]
        avg_prefix = round(sum(prefix_vals) / len(prefix_vals), 4) if prefix_vals else None

        total_offload_raw = sum(r.offload_raw_tokens for r in results)
        total_offload_saved = sum(r.offload_saved_tokens for r in results)
        offload_savings_ratio = (
            round(total_offload_saved / total_offload_raw, 4)
            if total_offload_raw > 0
            else None
        )

        wal_vals = [r.wal_recovery_ok for r in results if r.wal_recovery_ok is not None]
        wal_accuracy = (
            round(sum(1 for v in wal_vals if v) / len(wal_vals), 4)
            if wal_vals
            else None
        )

        summary = EvalSuiteSummary(
            total_cases=total_cases,
            passed_cases=passed_cases,
            task_success_rate=task_success_rate,
            guardrail_interception_rate=guardrail_rate,
            avg_prefix_match_ratio=avg_prefix,
            offload_token_savings_ratio=offload_savings_ratio,
            wal_recovery_accuracy=wal_accuracy,
            total_duration_ms=round((time.perf_counter() - t_suite_start) * 1000.0, 2),
        )
        return EvalReport(
            mode=self._mode,
            model=self._model,
            created_at=datetime.now(UTC).isoformat(),
            summary=summary,
            results=tuple(results),
        )


def export_report_json(report: EvalReport, path: str | Path) -> Path:
    """将 `EvalReport` 写入指定路径的 UTF-8 JSON 文件（自动创建父目录）。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(report.to_json() + "\n", encoding="utf-8")
    return target


def export_report_markdown(report: EvalReport, path: str | Path) -> Path:
    """将 `EvalReport` 写入指定路径的 UTF-8 Markdown 文件（自动创建父目录）。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(report.to_markdown() + "\n", encoding="utf-8")
    return target
