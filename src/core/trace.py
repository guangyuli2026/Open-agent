"""Structured JSONL tracing and run-level telemetry aggregation."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class TraceEvent:
    """单条不可变运行时观测事件，支持通过 parent_run_id 串联父子 Agent 链路。"""

    ts: str
    run_id: str
    event_type: str
    turn_index: int
    agent: str
    latency_ms: float | None = None
    data: dict[str, Any] = field(default_factory=dict)
    parent_run_id: str | None = None


class JsonlTracer:
    """Crash-safe append-only JSONL tracer with in-memory event buffer for tests/evals."""

    def __init__(self, log_path: str | Path | None = None) -> None:
        self._log_path = Path(log_path) if log_path is not None else None
        if self._log_path is not None:
            self._log_path.parent.mkdir(parents=True, exist_ok=True)
        self._events: list[TraceEvent] = []

    @property
    def events(self) -> list[TraceEvent]:
        return list(self._events)

    @property
    def log_path(self) -> Path | None:
        return self._log_path

    def emit(
        self,
        *,
        run_id: str,
        event_type: str,
        turn_index: int = 0,
        agent: str = "",
        latency_ms: float | None = None,
        data: dict[str, Any] | None = None,
        parent_run_id: str | None = None,
    ) -> TraceEvent:
        """Record an event in memory and immediately flush one JSON line if log_path is set."""
        event = TraceEvent(
            ts=datetime.now(UTC).isoformat(),
            run_id=run_id,
            event_type=event_type,
            turn_index=turn_index,
            agent=agent,
            latency_ms=round(latency_ms, 3) if latency_ms is not None else None,
            data=dict(data) if data else {},
            parent_run_id=parent_run_id,
        )
        self._events.append(event)
        if self._log_path is not None:
            line = json.dumps(asdict(event), ensure_ascii=False)
            with self._log_path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
        return event

    def summarize(self) -> dict[str, Any]:
        """Compute aggregate token, cache-hit, and event counts from recorded model_turn events."""
        prompt_tokens = 0
        completion_tokens = 0
        cache_hit_tokens = 0
        event_counts: dict[str, int] = {}

        for ev in self._events:
            event_counts[ev.event_type] = event_counts.get(ev.event_type, 0) + 1
            if ev.event_type == "model_response":
                prompt_tokens += int(ev.data.get("prompt_tokens", 0))
                completion_tokens += int(ev.data.get("completion_tokens", 0))
                cache_hit_tokens += int(ev.data.get("prompt_cache_hit_tokens", 0))

        cache_hit_rate = (cache_hit_tokens / prompt_tokens) if prompt_tokens > 0 else 0.0
        return {
            "total_events": len(self._events),
            "event_counts": event_counts,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "prompt_cache_hit_tokens": cache_hit_tokens,
            "prompt_cache_hit_rate": round(cache_hit_rate, 4),
        }
