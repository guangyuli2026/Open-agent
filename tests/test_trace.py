"""Offline unit tests for JsonlTracer persistence and telemetry summary."""

from __future__ import annotations

import json
from pathlib import Path

from src.core.trace import JsonlTracer


def test_jsonl_tracer_persists_and_summarizes(tmp_path: Path) -> None:
    log_file = tmp_path / "run_1" / "trace.jsonl"
    tracer = JsonlTracer(log_path=log_file)

    tracer.emit(run_id="run_1", event_type="turn_start", turn_index=1, agent="Triage")
    tracer.emit(
        run_id="run_1",
        event_type="model_response",
        turn_index=1,
        agent="Triage",
        latency_ms=123.4567,
        data={
            "prompt_tokens": 2000,
            "completion_tokens": 100,
            "prompt_cache_hit_tokens": 1500,
        },
    )
    tracer.emit(
        run_id="run_1",
        event_type="model_response",
        turn_index=2,
        agent="Coder",
        latency_ms=98.2,
        data={
            "prompt_tokens": 1000,
            "completion_tokens": 50,
            "prompt_cache_hit_tokens": 600,
        },
    )

    lines = log_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 3
    first = json.loads(lines[0])
    assert first["run_id"] == "run_1"
    assert first["event_type"] == "turn_start"

    second = json.loads(lines[1])
    assert second["latency_ms"] == 123.457

    summary = tracer.summarize()
    assert summary["total_events"] == 3
    assert summary["prompt_tokens"] == 3000
    assert summary["completion_tokens"] == 150
    assert summary["prompt_cache_hit_tokens"] == 2100
    assert summary["prompt_cache_hit_rate"] == 0.7
