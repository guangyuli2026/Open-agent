"""Structured JSONL tracing and run-level telemetry aggregation."""

from __future__ import annotations

import json
import queue
import threading
from collections import deque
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


class _FlushSentinel:
    """异步写盘队列刷盘同步信号。"""

    def __init__(self) -> None:
        self.done = threading.Event()


class JsonlTracer:
    """Append-only JSONL tracer with optional bounded memory and background batch writer."""

    def __init__(
        self,
        log_path: str | Path | None = None,
        *,
        max_memory_events: int | None = None,
        async_write: bool = False,
    ) -> None:
        if max_memory_events is not None and max_memory_events < 0:
            raise ValueError(
                f"max_memory_events must be >= 0 or None, got {max_memory_events}."
            )
        self._log_path = Path(log_path) if log_path is not None else None
        if self._log_path is not None:
            self._log_path.parent.mkdir(parents=True, exist_ok=True)
        self._max_memory_events = max_memory_events
        self._async_write = async_write and self._log_path is not None

        if max_memory_events is None:
            self._events_list: list[TraceEvent] | None = []
            self._events_deque: deque[TraceEvent] | None = None
        elif max_memory_events == 0:
            self._events_list = None
            self._events_deque = None
        else:
            self._events_list = None
            self._events_deque = deque(maxlen=max_memory_events)

        # O(1) 增量聚合计数器：即使 max_memory_events=0 或环形淘汰后仍保持精确统计
        self._total_events = 0
        self._event_counts: dict[str, int] = {}
        self._prompt_tokens = 0
        self._completion_tokens = 0
        self._cache_hit_tokens = 0

        self._lock = threading.Lock()
        self._write_queue: queue.SimpleQueue[str | _FlushSentinel | None] | None = None
        self._writer_thread: threading.Thread | None = None
        self._closed = False

    def __enter__(self) -> JsonlTracer:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @property
    def events(self) -> list[TraceEvent]:
        with self._lock:
            if self._events_list is not None:
                return list(self._events_list)
            if self._events_deque is not None:
                return list(self._events_deque)
            return []

    @property
    def log_path(self) -> Path | None:
        return self._log_path

    def _ensure_writer_started(self) -> queue.SimpleQueue[str | _FlushSentinel | None]:
        """惰性启动后台批量写盘线程，避免未写入实例残留后台线程。"""
        if self._write_queue is not None and self._writer_thread is not None:
            return self._write_queue
        assert self._log_path is not None
        wq: queue.SimpleQueue[str | _FlushSentinel | None] = queue.SimpleQueue()
        log_path = self._log_path

        def _writer_loop() -> None:
            batch: list[str] = []
            with log_path.open("a", encoding="utf-8") as fh:
                while True:
                    item = wq.get()
                    if item is None:
                        if batch:
                            fh.write("".join(batch))
                            fh.flush()
                            batch.clear()
                        break
                    if isinstance(item, _FlushSentinel):
                        if batch:
                            fh.write("".join(batch))
                            fh.flush()
                            batch.clear()
                        item.done.set()
                        continue
                    batch.append(item)
                    # 尽量合并同批已就绪行，减少系统调用与 flush 次数
                    while len(batch) < 64:
                        try:
                            nxt = wq.get_nowait()
                        except queue.Empty:
                            break
                        if nxt is None:
                            fh.write("".join(batch))
                            fh.flush()
                            batch.clear()
                            return
                        if isinstance(nxt, _FlushSentinel):
                            fh.write("".join(batch))
                            fh.flush()
                            batch.clear()
                            nxt.done.set()
                            break
                        batch.append(nxt)
                    if batch:
                        fh.write("".join(batch))
                        fh.flush()
                        batch.clear()

        thread = threading.Thread(
            target=_writer_loop,
            name="jsonl-tracer-writer",
            daemon=True,
        )
        self._write_queue = wq
        self._writer_thread = thread
        thread.start()
        return wq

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
        """Record an event with bounded memory and sync/async JSONL persistence."""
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
        with self._lock:
            self._total_events += 1
            self._event_counts[event_type] = self._event_counts.get(event_type, 0) + 1
            if event_type == "model_response":
                self._prompt_tokens += int(event.data.get("prompt_tokens", 0))
                self._completion_tokens += int(event.data.get("completion_tokens", 0))
                self._cache_hit_tokens += int(event.data.get("prompt_cache_hit_tokens", 0))
            if self._events_list is not None:
                self._events_list.append(event)
            elif self._events_deque is not None:
                self._events_deque.append(event)

            if self._log_path is not None and not self._closed:
                line = json.dumps(asdict(event), ensure_ascii=False) + "\n"
                if self._async_write:
                    wq = self._ensure_writer_started()
                    wq.put(line)
                else:
                    with self._log_path.open("a", encoding="utf-8") as fh:
                        fh.write(line)
                        fh.flush()
        return event

    def flush(self, timeout: float = 5.0) -> None:
        """在异步写盘模式下等待已入队事件全部落盘。"""
        with self._lock:
            wq = self._write_queue
            if wq is None or self._closed:
                return
            sentinel = _FlushSentinel()
            wq.put(sentinel)
        sentinel.done.wait(timeout=timeout)

    def close(self, timeout: float = 5.0) -> None:
        """幂等停止后台写盘线程并确保已入队日志全部刷盘释放文件句柄。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            wq = self._write_queue
            thread = self._writer_thread
            self._write_queue = None
            self._writer_thread = None
        if wq is not None:
            wq.put(None)
        if thread is not None:
            thread.join(timeout=timeout)

    def summarize(self) -> dict[str, Any]:
        """Compute exact aggregate token, cache-hit, and event counts in O(1)."""
        with self._lock:
            prompt_tokens = self._prompt_tokens
            completion_tokens = self._completion_tokens
            cache_hit_tokens = self._cache_hit_tokens
            total_events = self._total_events
            event_counts = dict(self._event_counts)

        cache_hit_rate = (cache_hit_tokens / prompt_tokens) if prompt_tokens > 0 else 0.0
        return {
            "total_events": total_events,
            "event_counts": event_counts,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "prompt_cache_hit_tokens": cache_hit_tokens,
            "prompt_cache_hit_rate": round(cache_hit_rate, 4),
        }
