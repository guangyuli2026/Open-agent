"""Step 5 上下文治理模块（Offload 落盘切片 + Cache-Aware 高水位冷却压缩）离线单元测试（AC1–AC6）。

覆盖范围：
  - AC1：`validate_offload_id` 安全拦截（`..`、斜杠、NTFS `:`、Windows 设备保留名、控制字符）、
    `FileOffloadStore` 原子写入、精确字节/行/Token 统计、单行超长 JSON 预览截断、
    符号链接/重解析点逃逸防御、`read_slice` 1-based 分页与 `keyword` 大小写不敏感过滤、
    `offset = end_line + 1` 翻页不变量、`max_slice_chars` 截断、`OffloadNotFoundError`、
    以及基于 `asyncio.to_thread` 的非阻塞 I/O 验证。
  - AC2：`OffloadMiddleware` 阈值判定、紧凑指引摘要、`context_offload` Trace（含 `saved_tokens`）、
    防递归卸载（强制跳过 `read_offload_slice`）、`create_offload_tools` 隐藏 `ctx: TurnContext`
    且 LLM Schema 零暴露 `run_id`、跨 Run 越权读取阻断、磁盘 `OSError` 内存截断降级与
    `CancelledError`/`OffloadPathError` 原样传播。
  - AC3：全量真实上下文水位估算（静态/异步 `InstructionsProvider` + `output_type` 降级 Schema +
    `agent.tools`/`agent.handoffs` Schema + `snapshot.messages`），与 `Runner._call_model_turn`
    `local_prompt_estimate` 精确对齐；专项回归证明仅 `messages` 低于水位但全量超水位时精准触发压缩。
  - AC4：滞回冷却保护（`ctx.last_compact_turn` 与 `snapshot.last_compact_turn` 双向同步，
    冷却期内不重复压缩，冷却期满与 `resume_from_snapshot` 续聊后正常触发）；不可变 System Prefix
    跨轮字节级 100% 一致与手动前导 `system` 消息零篡改验证。
  - AC5：`tool_call_id` 原子成组切分（并发多工具、乱序历史、孤儿 `tool` 清理，零孤儿 `tool` 与
    零悬空 `tool_calls`）、抗压缩 `working_state` 锚点多轮压缩无损保留、Offload `ref_id` 保留、
    同步/异步自定义 `Summarizer`、异常降级规则摘要器、`asyncio.CancelledError` 零脏写传播与
    高并发多 Run 共享实例零串扰。
  - AC6：推荐装配顺序下 `ToolOutputGuardrail` + `TokenBudgetMiddleware` + `OffloadMiddleware` +
    `DoomLoopMiddleware` + `CompactionMiddleware` 与 `Runner` 全栈联调（脱敏先于落盘、报错识别先于落盘、
    硬预算熔断先于压缩）。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import threading
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import pytest
from pydantic import BaseModel

from src.core.exceptions import ModelBehaviorError
from src.core.guardrails import tool_output_guardrail
from src.core.handoffs import handoff
from src.core.hooks import DoomLoopMiddleware, TokenBudgetMiddleware
from src.core.protocols import OffloadStore
from src.core.runner import Runner
from src.core.tool import function_tool, to_openai_tool_schema
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    GuardrailDecision,
    Message,
    ModelChunk,
    RunConfig,
    RunSnapshot,
    SliceResult,
    TokenUsage,
    ToolCall,
    ToolSpec,
    TurnContext,
)
from src.governance import (
    COMPACTION_SUMMARY_META_KEY,
    READ_OFFLOAD_SLICE_TOOL_NAME,
    CompactionMiddleware,
    ContextTokenEstimate,
    FileOffloadStore,
    OffloadError,
    OffloadMiddleware,
    OffloadNotFoundError,
    OffloadPathError,
    build_anchored_summary_message,
    create_offload_tools,
    deterministic_rule_summarizer,
    estimate_turn_context_tokens,
    format_offload_summary,
    format_working_state_anchor,
    group_messages_atomically,
    validate_offload_id,
)
from src.providers.token_counter import TiktokenCounter, create_token_counter

# ---------------------------------------------------------------------------
# 测试通用离线辅助夹具与脚本化 Provider
# ---------------------------------------------------------------------------


class _ScriptedProvider:
    """离线确定性脚本化 Provider：按轮次顺序返回预设 chunk，并记录每轮收到的消息与工具 Schema。"""

    def __init__(self, turns: Sequence[Sequence[ModelChunk]]) -> None:
        self._turns: list[list[ModelChunk]] = [list(t) for t in turns]
        self._idx = 0
        self.received_messages: list[list[Message]] = []
        self.received_tools: list[list[dict[str, Any]]] = []
        self.received_response_formats: list[dict[str, Any] | None] = []

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """记录当前轮请求快照并按脚本逐个产出 `ModelChunk`。"""
        _ = (model, temperature)
        self.received_messages.append(list(messages))
        self.received_tools.append(list(tools))
        self.received_response_formats.append(response_format)
        chunks = self._turns[self._idx]
        self._idx += 1
        for chunk in chunks:
            yield chunk


def _tool_turn(
    tool_calls: Sequence[tuple[str, str, dict[str, Any]]],
    *,
    prompt_tokens: int = 100,
    completion_tokens: int = 20,
) -> list[ModelChunk]:
    """快速构造单轮发起一个或多个工具调用的 `ModelChunk` 序列。"""
    chunks: list[ModelChunk] = []
    for idx, (cid, name, args) in enumerate(tool_calls):
        chunks.append(
            ModelChunk(
                kind="tool_call_delta",
                tool_call_index=idx,
                tool_call_id=cid,
                tool_name=name,
                arguments_delta=json.dumps(args, ensure_ascii=False),
            )
        )
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


def _text_turn(
    text: str,
    *,
    prompt_tokens: int = 120,
    completion_tokens: int = 25,
) -> list[ModelChunk]:
    """快速构造单轮返回最终文本回复的 `ModelChunk` 序列。"""
    return [
        ModelChunk(kind="text_delta", text=text),
        ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
        ),
        ModelChunk(kind="done"),
    ]


def _make_turn_context(
    *,
    run_id: str = "run_gov_test",
    messages: list[Message] | None = None,
    instructions: Any = "You are a helpful governance test assistant.",
    model: str = "gpt-4o-mini",
    tools: list[ToolSpec] | None = None,
    handoffs: list[Any] | None = None,
    output_type: type[Any] | None = None,
    config: RunConfig | None = None,
    turn_count: int = 1,
    last_compact_turn: int = -999,
    working_state: dict[str, Any] | None = None,
    user_context: Any = None,
    cancel_event: asyncio.Event | None = None,
) -> TurnContext:
    """构造可灵活定制的 `TurnContext`，供单元测试独立调用中间件与估算函数。"""
    agent = Agent(
        name="GovTester",
        instructions=instructions,
        model=model,
        tools=list(tools or []),
        handoffs=list(handoffs or []),
        output_type=output_type,
    )
    snapshot = RunSnapshot(
        run_id=run_id,
        root_agent=agent.name,
        active_agent=agent.name,
        messages=list(messages) if messages is not None else [Message(role="user", content="hello")],
        turn_count=turn_count,
        last_compact_turn=last_compact_turn,
        working_state=dict(working_state or {}),
    )
    return TurnContext(
        snapshot=snapshot,
        agent=agent,
        config=config or RunConfig(),
        last_compact_turn=last_compact_turn,
        user_context=user_context,
        cancel_event=cancel_event,
    )


def _assert_zero_orphan_tools_and_dangling_calls(messages: Sequence[Message]) -> None:
    """严格校验消息序列不变量：零孤儿 `role='tool'`，零悬空 `assistant.tool_calls`。"""
    pending_call_ids: set[str] = set()
    for idx, msg in enumerate(messages):
        if msg.role == "assistant" and msg.tool_calls:
            # 之前的 tool_calls 在进入新一轮 assistant 前必须已全部配对完毕
            assert not pending_call_ids, (
                f"Dangling tool_calls {pending_call_ids} before assistant message at index {idx}."
            )
            pending_call_ids = {tc.id for tc in msg.tool_calls}
        elif msg.role == "tool":
            assert msg.tool_call_id in pending_call_ids, (
                f"Orphan tool message at index {idx} with tool_call_id={msg.tool_call_id!r}, "
                f"pending={pending_call_ids}."
            )
            pending_call_ids.remove(msg.tool_call_id)
        else:
            assert not pending_call_ids, (
                f"Dangling tool_calls {pending_call_ids} before role={msg.role!r} at index {idx}."
            )
    assert not pending_call_ids, f"Unresolved dangling tool_calls at end of history: {pending_call_ids}."


# ---------------------------------------------------------------------------
# AC1：`FileOffloadStore` 落盘、受控切片、非阻塞 I/O 与路径安全
# ---------------------------------------------------------------------------


def test_ac1_validate_offload_id_accepts_valid_and_rejects_malicious() -> None:
    """验证 `validate_offload_id` 精准放行合法 ID 并拦截路径穿越、斜杠、NTFS 冒号与 Windows 保留名。"""
    # 合法边界：单字符、常见连字符/下划线/点号、128 字符上限、非保留近似词
    valid_ids = [
        "a",
        "run_2026-12-20.v1",
        "off_call_01_deadbeef",
        "COM0",
        "LPT0",
        "CONSOLE",
        "NUL2",
        "A" + "b" * 127,
    ]
    for candidate in valid_ids:
        assert validate_offload_id(candidate, kind="run_id") == candidate

    # 恶意/非法 ID：空串、超长、非 str、.. 穿越、正反斜杠、NTFS ADS 冒号、空格/NUL/换行、Windows 设备名
    malicious_ids: list[Any] = [
        "",
        "A" * 129,
        None,
        12345,
        "..",
        "../evil",
        "..\\evil",
        "run..id",
        "run..",
        ".hidden",
        "-leading-dash",
        "_leading_underscore",
        "a/b",
        "a\\b",
        "/etc/passwd",
        "C:\\Windows\\System32",
        "C:evil",
        "run:ads_stream",
        "run with space",
        "run\x00null",
        "run_newline\n",
        "CON",
        "con",
        "Prn.txt",
        "AUX.log.bak",
        "nul",
        "NUL.txt",
        "COM1",
        "com9.dat",
        "LPT1",
        "lpt9.json",
    ]
    for bad in malicious_ids:
        with pytest.raises(OffloadPathError):
            validate_offload_id(cast(str, bad), kind="ref_id")


def test_ac1_file_offload_store_constructor_validation_and_protocol(tmp_path: Path) -> None:
    """验证 `FileOffloadStore` 构造边界校验、默认 `TokenCounter` 及 `OffloadStore` 协议兼容性。"""
    store = FileOffloadStore(tmp_path / "offload_root")
    # 静态/运行时属性与协议方法检查
    protocol_view: OffloadStore = store
    assert protocol_view is store
    assert store.base_dir == tmp_path / "offload_root"
    assert isinstance(store.token_counter, TiktokenCounter)

    # 非法 base_dir 或越界参数必须立即抛 ValueError
    with pytest.raises(ValueError):
        FileOffloadStore("")
    with pytest.raises(ValueError):
        FileOffloadStore("   ")
    with pytest.raises(ValueError):
        FileOffloadStore("bad\x00dir")
    with pytest.raises(ValueError):
        FileOffloadStore(tmp_path, preview_head_lines=-1)
    with pytest.raises(ValueError):
        FileOffloadStore(tmp_path, preview_tail_lines=-1)
    with pytest.raises(ValueError):
        FileOffloadStore(tmp_path, preview_max_chars=0)
    with pytest.raises(ValueError):
        FileOffloadStore(tmp_path, max_slice_limit=0)
    with pytest.raises(ValueError):
        FileOffloadStore(tmp_path, max_slice_chars=0)


async def test_ac1_put_atomic_write_exact_counts_and_preview_bounds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证原子写入、精确字节/行/Token 统计、单行超长 JSON 预览截断及写入失败清理 `.tmp`。"""
    counter = TiktokenCounter("o200k_base")
    store = FileOffloadStore(
        tmp_path / "store",
        token_counter=counter,
        preview_head_lines=3,
        preview_tail_lines=2,
        preview_max_chars=240,
    )

    # 1. 多行含多字节 UTF-8 文本：校验精确路径、无残留 .tmp、精确计数与头尾省略预览
    lines = [f"line-{i:03d} 中文日志 payload=value_{i}" for i in range(1, 26)]
    raw_multi = "\n".join(lines) + "\n"
    ref = await store.put("run_alpha", "call/../../bad:id*1", raw_multi)

    # 恶意 tool_call_id 应被清洗为安全 ref_id，且文件精准落盘于 <base>/<run_id>/offloads/<ref_id>.txt
    assert validate_offload_id(ref.ref_id, kind="ref_id") == ref.ref_id
    target_file = store.base_dir / "run_alpha" / "offloads" / f"{ref.ref_id}.txt"
    assert target_file.is_file()
    assert target_file.read_text(encoding="utf-8") == raw_multi
    assert list((store.base_dir / "run_alpha" / "offloads").glob(".*.tmp")) == []

    assert ref.run_id == "run_alpha"
    assert ref.tool_call_id == "call/../../bad:id*1"
    assert ref.byte_size == len(raw_multi.encode("utf-8"))
    assert ref.line_count == 25
    assert ref.token_count == counter.count_text(raw_multi)
    assert len(ref.preview) <= 240
    assert "line-001" in ref.preview
    assert "line-025" in ref.preview
    assert "20 lines omitted" in ref.preview

    # 2. 单行超长压缩 JSON（line_count == 1，100 KB）：头尾截断且严格满足 preview_max_chars
    giant_json = json.dumps({"head_marker": "START_JSON", "items": ["x" * 100] * 900, "tail_marker": "END_JSON"})
    assert "\n" not in giant_json
    ref_single = await store.put("run_alpha", "call_json", giant_json)
    assert ref_single.line_count == 1
    assert ref_single.byte_size == len(giant_json.encode("utf-8"))
    assert len(ref_single.preview) <= 240
    assert "START_JSON" in ref_single.preview
    assert "END_JSON" in ref_single.preview
    assert "[truncated]" in ref_single.preview

    # 3. 多行且单行极长（触发头尾省略 + 超长行二次配额截断）：仍严格满足 preview_max_chars
    long_lines = "\n".join(f"ROW_{i}_" + ("Z" * 300) + f"_TAIL_{i}" for i in range(1, 15))
    ref_long_lines = await store.put("run_alpha", "call_long_rows", long_lines)
    assert ref_long_lines.line_count == 14
    assert len(ref_long_lines.preview) <= 240
    assert "9 lines omitted" in ref_long_lines.preview

    # 4. 空文本边界与 preview_head_lines=0 / preview_tail_lines=0 边界
    ref_empty = await store.put("run_alpha", "call_empty", "")
    assert ref_empty.byte_size == 0
    assert ref_empty.line_count == 0
    assert ref_empty.preview == ""

    zero_preview_store = FileOffloadStore(
        tmp_path / "zero_prev",
        preview_head_lines=0,
        preview_tail_lines=0,
        preview_max_chars=120,
    )
    ref_zero = await zero_preview_store.put("run_z", "c1", "a\nb\nc\n")
    assert len(ref_zero.preview) <= 120
    assert "3 lines omitted" in ref_zero.preview

    # 5. 原子切换异常时必须尽力清理临时 .tmp 文件且不留下半截目标文件
    def _failing_replace(src: Any, dst: Any) -> None:
        raise OSError("simulated atomic replace failure")

    monkeypatch.setattr(os, "replace", _failing_replace)
    with pytest.raises(OSError, match="simulated atomic replace failure"):
        await store.put("run_fail_tmp", "call_fail", "should not persist")

    fail_offloads = store.base_dir / "run_fail_tmp" / "offloads"
    assert list(fail_offloads.glob(".*.tmp")) == []
    assert list(fail_offloads.glob("*.txt")) == []


async def test_ac1_symlink_and_reparse_point_escape_blocked(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 `base_dir`、`run_dir`、`offloads_dir` 与目标文件命中符号链接或重解析点均抛 `OffloadPathError`。"""
    outside_dir = tmp_path / "outside_secret"
    outside_dir.mkdir()
    outside_file = outside_dir / "secret.txt"
    outside_file.write_text("TOP_SECRET", encoding="utf-8")

    # 1. 若宿主机允许创建目录/文件符号链接，执行真实 OS 级 symlink 拦截验证
    real_base = tmp_path / "real_store"
    real_offloads = real_base / "run_sym" / "offloads"
    real_offloads.mkdir(parents=True)
    sym_file = real_offloads / "off_escape.txt"
    try:
        sym_file.symlink_to(outside_file)
        store_real = FileOffloadStore(real_base)
        with pytest.raises(OffloadPathError):
            await store_real.read_slice("run_sym", "off_escape")
    except OSError:
        # Windows 非特权账号下若无 SeCreateSymbolicLinkPrivilege，交由下方确定性 mock 验证
        pass

    # 2. 确定性覆盖全部 4 级路径（base_dir / run_dir / offloads_dir / target_path）symlink 拦截
    store = FileOffloadStore(tmp_path / "mock_store")
    ref = await store.put("run_safe", "call_1", "hello\nworld\n")

    base_resolved = store.base_dir.resolve(strict=False)
    target_paths = [
        store.base_dir,
        base_resolved / "run_safe",
        base_resolved / "run_safe" / "offloads",
        base_resolved / "run_safe" / "offloads" / f"{ref.ref_id}.txt",
    ]
    real_is_symlink = Path.is_symlink

    for poisoned in target_paths:
        monkeypatch.setattr(
            Path,
            "is_symlink",
            lambda self, target=poisoned: self == target or real_is_symlink(self),
        )
        with pytest.raises(OffloadPathError):
            await store.read_slice("run_safe", ref.ref_id)
    monkeypatch.setattr(Path, "is_symlink", real_is_symlink)

    # 3. 确定性覆盖 Windows NTFS 重解析点标签（IO_REPARSE_TAG_MOUNT_POINT = 0xA0000003）拦截
    real_lstat = os.lstat

    class _FakeStat:
        def __init__(self, real_st: os.stat_result, tag: int) -> None:
            self.st_mode = real_st.st_mode
            self.st_reparse_tag = tag

    poisoned_dir = base_resolved / "run_safe" / "offloads"

    def _fake_lstat(path: Any, *args: Any, **kwargs: Any) -> Any:
        st = real_lstat(path, *args, **kwargs)
        if Path(path) == poisoned_dir:
            return _FakeStat(st, 0xA0000003)
        return st

    monkeypatch.setattr(os, "lstat", _fake_lstat)
    with pytest.raises(OffloadPathError):
        await store.read_slice("run_safe", ref.ref_id)


async def test_ac1_read_slice_pagination_keyword_char_cap_and_errors(tmp_path: Path) -> None:
    """验证 `read_slice` 1-based 分页、关键词过滤、翻页不变量、`max_slice_chars` 截断与异常分支。"""
    store = FileOffloadStore(tmp_path / "slice_store", max_slice_limit=4, max_slice_chars=120)

    raw_lines = [
        "alpha ok",
        "ERROR db timeout #1",
        "beta ok",
        "Error cache miss #2",
        "gamma ok",
        "eRrOr gateway 503 #3",
        "delta ok",
        "ERROR retry exhausted #4",
        "epsilon ok",
    ]
    ref = await store.put("run_slice", "call_logs", "\n".join(raw_lines))

    # 1. 无关键词连续翻页：验证 offset = end_line + 1 完整无漏行、无重复扫完全文件
    collected: list[str] = []
    offset = 1
    pages = 0
    while True:
        pages += 1
        page = await store.read_slice("run_slice", ref.ref_id, offset=offset, limit=3)
        assert page.total_lines == 9
        assert page.matched_lines is None
        if page.content:
            collected.extend(page.content.splitlines())
        if not page.truncated:
            assert page.end_line == 9
            break
        offset = page.end_line + 1
    assert pages == 3
    assert collected == [f"L{idx}: {text}" for idx, text in enumerate(raw_lines, start=1)]

    # 2. limit 超过 max_slice_limit 时自动夹紧至 4 行
    clamped = await store.read_slice("run_slice", ref.ref_id, offset=1, limit=999)
    assert clamped.start_line == 1
    assert clamped.end_line == 4
    assert clamped.truncated is True

    # 3. 大小写不敏感关键词过滤 + offset = end_line + 1 连续翻页 + 全局 matched_lines 精确性
    kw_p1 = await store.read_slice("run_slice", ref.ref_id, offset=1, limit=2, keyword="error")
    assert kw_p1.start_line == 2
    assert kw_p1.end_line == 4
    assert kw_p1.total_lines == 9
    assert kw_p1.matched_lines == 4
    assert kw_p1.truncated is True
    assert kw_p1.content.splitlines() == ["L2: ERROR db timeout #1", "L4: Error cache miss #2"]

    kw_p2 = await store.read_slice(
        "run_slice", ref.ref_id, offset=kw_p1.end_line + 1, limit=2, keyword="ERROR"
    )
    assert kw_p2.start_line == 6
    assert kw_p2.end_line == 8
    assert kw_p2.total_lines == 9
    assert kw_p2.matched_lines == 4
    assert kw_p2.truncated is False
    assert kw_p2.content.splitlines() == ["L6: eRrOr gateway 503 #3", "L8: ERROR retry exhausted #4"]

    # 4. offset 越界与关键词零匹配 / 仅前文匹配时的空页边界
    past_eof = await store.read_slice("run_slice", ref.ref_id, offset=100, limit=10)
    assert past_eof == SliceResult(
        ref_id=ref.ref_id,
        content="",
        start_line=0,
        end_line=0,
        total_lines=9,
        truncated=False,
        matched_lines=None,
    )

    no_match = await store.read_slice("run_slice", ref.ref_id, offset=1, limit=10, keyword="NO_SUCH_TERM")
    assert no_match.content == ""
    assert no_match.start_line == 0
    assert no_match.end_line == 0
    assert no_match.total_lines == 9
    assert no_match.truncated is False
    assert no_match.matched_lines == 0

    only_earlier = await store.read_slice("run_slice", ref.ref_id, offset=9, limit=10, keyword="error")
    assert only_earlier.content == ""
    assert only_earlier.start_line == 0
    assert only_earlier.end_line == 0
    assert only_earlier.truncated is False
    # 全局匹配计数仍准确返回全文件 4 条
    assert only_earlier.matched_lines == 4

    # 5. max_slice_chars 字符截断边界（单行超长 + 多行提前停止）
    char_store = FileOffloadStore(tmp_path / "char_store", max_slice_chars=50)
    ref_single = await char_store.put("run_c", "c1", "X" * 300)
    single_slice = await char_store.read_slice("run_c", ref_single.ref_id, offset=1, limit=10)
    assert len(single_slice.content) == 50
    assert single_slice.content.startswith("L1: ")
    assert single_slice.start_line == 1
    assert single_slice.end_line == 1
    assert single_slice.total_lines == 1
    assert single_slice.truncated is True

    # 多行场景下第 2 行超字符上限，应仅收第 1 行并置 truncated=True，下一页从第 2 行起
    ref_multi_char = await char_store.put(
        "run_c",
        "c2",
        "ERROR " + ("A" * 30) + "\nERROR " + ("B" * 30) + "\nERROR " + ("C" * 30),
    )
    mc1 = await char_store.read_slice("run_c", ref_multi_char.ref_id, offset=1, limit=10, keyword="ERROR")
    assert mc1.start_line == 1
    assert mc1.end_line == 1
    assert mc1.truncated is True
    assert mc1.matched_lines == 3
    mc2 = await char_store.read_slice(
        "run_c", ref_multi_char.ref_id, offset=mc1.end_line + 1, limit=10, keyword="ERROR"
    )
    assert mc2.start_line == 2
    assert mc2.end_line == 2
    assert mc2.truncated is True

    # 6. 非法 offset/limit、不存在 ref_id 与恶意路径参数
    with pytest.raises(ValueError):
        await store.read_slice("run_slice", ref.ref_id, offset=0)
    with pytest.raises(ValueError):
        await store.read_slice("run_slice", ref.ref_id, limit=0)
    with pytest.raises(OffloadNotFoundError):
        await store.read_slice("run_slice", "off_does_not_exist")
    with pytest.raises(OffloadPathError):
        await store.read_slice("../escape", ref.ref_id)
    with pytest.raises(OffloadPathError):
        await store.read_slice("run_slice", "../escape")


async def test_ac1_non_blocking_async_io_via_to_thread(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 `put` 与 `read_slice` 通过 `asyncio.to_thread` 在工作线程执行，绝不阻塞主事件循环。"""
    store = FileOffloadStore(tmp_path / "async_io")
    main_tid = threading.get_ident()
    worker_tids: list[int] = []

    orig_put_sync = store._put_sync
    orig_read_sync = store._read_slice_sync

    def _wrapped_put_sync(*args: Any, **kwargs: Any) -> Any:
        worker_tids.append(threading.get_ident())
        time.sleep(0.05)
        return orig_put_sync(*args, **kwargs)

    def _wrapped_read_sync(*args: Any, **kwargs: Any) -> Any:
        worker_tids.append(threading.get_ident())
        time.sleep(0.05)
        return orig_read_sync(*args, **kwargs)

    monkeypatch.setattr(store, "_put_sync", _wrapped_put_sync)
    monkeypatch.setattr(store, "_read_slice_sync", _wrapped_read_sync)

    heartbeats = 0
    stop_heartbeat = asyncio.Event()

    async def _heartbeat() -> None:
        nonlocal heartbeats
        while not stop_heartbeat.is_set():
            heartbeats += 1
            await asyncio.sleep(0.01)

    hb_task = asyncio.create_task(_heartbeat())
    try:
        ref = await store.put("run_thread", "call_io", "\n".join(f"row {i}" for i in range(500)))
        result = await store.read_slice("run_thread", ref.ref_id, offset=1, limit=20)
        assert result.total_lines == 500
    finally:
        stop_heartbeat.set()
        await hb_task

    assert len(worker_tids) == 2
    assert all(tid != main_tid for tid in worker_tids)
    # 约 100ms 阻塞工作线程 I/O 期间，事件循环心跳协程应至少调度多次
    assert heartbeats >= 3


# ---------------------------------------------------------------------------
# AC2：`OffloadMiddleware` 自动卸载、防递归与 `read_offload_slice` 跨 Run 隔离
# ---------------------------------------------------------------------------


async def test_ac2_offload_middleware_threshold_summary_and_trace(tmp_path: Path) -> None:
    """验证低于/等于阈值原样透传零落盘，超阈值自动落盘并返回紧凑指引文本与 `context_offload` Trace。"""
    store = FileOffloadStore(tmp_path / "mw_store")
    tracer = JsonlTracer(log_path=tmp_path / "trace.jsonl")
    mw = OffloadMiddleware(store, tracer=tracer)

    ctx = _make_turn_context(
        run_id="run_mw_1",
        turn_count=2,
        config=RunConfig(offload_token_threshold=80),
    )
    small_call = ToolCall(id="call_small", name="fetch_logs", arguments_json="{}")
    small_output = "short ok output"

    # 1. 小输出、空输出、阈值 <= 0 均不落盘、不发 Trace
    assert await mw.after_tool(ctx, small_call, small_output) == small_output
    assert await mw.after_tool(ctx, small_call, "") == ""
    assert not (store.base_dir / "run_mw_1").exists()

    ctx_disabled = _make_turn_context(
        run_id="run_mw_disabled",
        config=RunConfig(offload_token_threshold=0),
    )
    big_output = "\n".join(f"2026-12-20 line={i:03d} payload=some_verbose_diagnostic_record" for i in range(1, 80))
    assert await mw.after_tool(ctx_disabled, small_call, big_output) == big_output
    assert len(tracer.events) == 0

    # 2. 超过阈值自动卸载，返回包含全部关键元数据的紧凑摘要并发射 context_offload Trace
    big_call = ToolCall(id="call_big", name="fetch_logs", arguments_json="{}")
    summary = await mw.after_tool(ctx, big_call, big_output)

    assert "[Offloaded large output from tool 'fetch_logs']" in summary
    assert "ref_id: off_" in summary
    assert "total_lines: 79" in summary
    assert f"{READ_OFFLOAD_SLICE_TOOL_NAME}(" in summary
    assert "Preview:" in summary

    off_events = [ev for ev in tracer.events if ev.event_type == "context_offload"]
    assert len(off_events) == 1
    ev = off_events[0]
    assert ev.run_id == "run_mw_1"
    assert ev.turn_index == 2
    assert ev.agent == "GovTester"
    assert ev.data["tool"] == "fetch_logs"
    assert ev.data["tool_call_id"] == "call_big"
    assert ev.data["line_count"] == 79
    assert ev.data["raw_tokens"] > 80
    assert ev.data["summary_tokens"] < ev.data["raw_tokens"]
    assert ev.data["saved_tokens"] == ev.data["raw_tokens"] - ev.data["summary_tokens"]
    assert ev.data["saved_tokens"] > 0
    assert ev.data["threshold"] == 80


async def test_ac2_offload_middleware_prevents_recursive_offload(tmp_path: Path) -> None:
    """严防递归卸载：`read_offload_slice` 自身远超阈值的大输出也绝不触发二次卸载。"""
    store = FileOffloadStore(tmp_path / "norecurse_store")
    tracer = JsonlTracer()
    mw = OffloadMiddleware(store, tracer=tracer, skip_tool_names={"custom_raw_dump"})

    ctx = _make_turn_context(
        run_id="run_norecurse",
        config=RunConfig(offload_token_threshold=20),
    )
    huge_slice_output = "\n".join(f"L{i}: huge returned slice content row {i}" for i in range(1, 100))

    slice_call = ToolCall(id="c_slice", name=READ_OFFLOAD_SLICE_TOOL_NAME, arguments_json="{}")
    assert await mw.after_tool(ctx, slice_call, huge_slice_output) == huge_slice_output

    custom_skip_call = ToolCall(id="c_skip", name="custom_raw_dump", arguments_json="{}")
    assert await mw.after_tool(ctx, custom_skip_call, huge_slice_output) == huge_slice_output

    assert not (store.base_dir / "run_norecurse").exists()
    assert len(tracer.events) == 0


async def test_ac2_create_offload_tools_schema_security_and_cross_run_isolation(
    tmp_path: Path,
) -> None:
    """验证 `read_offload_slice` 工具属性、隐藏 `ctx` / 零暴露 `run_id` 以及跨 Run 越权阻断。"""
    store = FileOffloadStore(tmp_path / "iso_store")

    # 构造参数校验
    with pytest.raises(ValueError):
        create_offload_tools(store, default_limit=0, max_limit=10)
    with pytest.raises(ValueError):
        create_offload_tools(store, default_limit=10, max_limit=5)

    tools = create_offload_tools(store, default_limit=2, max_limit=3)
    assert len(tools) == 1
    spec = tools[0]
    assert spec.name == READ_OFFLOAD_SLICE_TOOL_NAME
    assert spec.risk == "read_only"
    assert spec.idempotency == "idempotent"
    assert spec.strict_json_schema is True

    # LLM JSON Schema 绝对不得暴露 ctx 或 run_id
    props = spec.parameters["properties"]
    assert "ctx" not in props
    assert "run_id" not in props
    assert set(props.keys()) == {"ref_id", "offset", "limit", "keyword"}
    openai_schema = to_openai_tool_schema(spec, include_strict=True)
    assert "run_id" not in json.dumps(openai_schema)

    # Run A 落盘敏感数据
    ref_a = await store.put(
        "run_A",
        "call_a",
        "line 1 ok\nline 2 ERROR secret_A\nline 3 ok\nline 4 ERROR secret_B\nline 5 ok\n",
    )

    # Run A 正常分页与关键词检索，且 limit 超过 max_limit=3 会被夹紧
    ctx_a = _make_turn_context(run_id="run_A")
    out_a = await spec.handler({"ref_id": ref_a.ref_id, "offset": 1, "limit": 100, "keyword": None}, ctx_a)
    assert f"ref_id={ref_a.ref_id}" in out_a
    assert "lines=1-3/5" in out_a
    assert "truncated=True" in out_a
    assert "offset=4, limit=3" in out_a

    # 非法 offset/limit 抛出 ModelBehaviorError 供模型自愈
    with pytest.raises(ModelBehaviorError):
        await spec.handler({"ref_id": ref_a.ref_id, "offset": 0, "limit": 2, "keyword": None}, ctx_a)
    with pytest.raises(ModelBehaviorError):
        await spec.handler({"ref_id": ref_a.ref_id, "offset": 1, "limit": 0, "keyword": None}, ctx_a)

    # 跨 Run 越权测试（直接调用 + 经 Runner 端到端验证）：Run B 伪造读取 Run A 的 ref_id 必然失败
    ctx_b = _make_turn_context(run_id="run_B")
    with pytest.raises(OffloadNotFoundError):
        await spec.handler({"ref_id": ref_a.ref_id, "offset": 1, "limit": 2, "keyword": None}, ctx_b)

    provider = _ScriptedProvider(
        [
            _tool_turn([("c_steal", READ_OFFLOAD_SLICE_TOOL_NAME, {"ref_id": ref_a.ref_id, "offset": 1, "limit": 2, "keyword": None})]),
            _text_turn("Cross-run access denied as expected."),
        ]
    )
    runner = Runner(provider=provider)
    agent_b = Agent(name="RunBAgent", instructions="test", model="gpt-4o-mini", tools=tools)
    snap_b = await runner.run(agent_b, "try read run_A artifact", run_id="run_B")
    assert snap_b.status == "completed"
    tool_msgs = [m for m in snap_b.messages if m.role == "tool"]
    assert len(tool_msgs) == 1
    assert tool_msgs[0].content is not None
    assert tool_msgs[0].content.startswith("Tool error (read_offload_slice):")
    assert "secret_A" not in tool_msgs[0].content


async def test_ac2_offload_middleware_oserror_fallback_and_critical_errors_propagate() -> None:
    """验证 `store.put` 抛 `OSError` 时优雅降级为有界内存截断，而 `CancelledError`/`OffloadPathError` 原样传播。"""

    class _FaultyStore:
        def __init__(self, exc: BaseException) -> None:
            self._exc = exc

        async def put(self, run_id: str, tool_call_id: str, raw_output: str) -> Any:
            raise self._exc

        async def read_slice(
            self,
            run_id: str,
            ref_id: str,
            *,
            offset: int = 1,
            limit: int = 80,
            keyword: str | None = None,
        ) -> SliceResult:
            raise NotImplementedError

    ctx = _make_turn_context(run_id="run_fault", config=RunConfig(offload_token_threshold=10))
    call = ToolCall(id="c_fault", name="big_tool", arguments_json="{}")
    big_text = "HEAD_MARKER_" + ("DATA " * 1500) + "_TAIL_MARKER"

    # 1. 磁盘 OSError：降级为内存头尾截断文本并发射 context_offload_failed Trace，不崩 Run
    tracer = JsonlTracer()
    mw_oserr = OffloadMiddleware(_FaultyStore(OSError("No space left on device")), tracer=tracer)
    degraded = await mw_oserr.after_tool(ctx, call, big_text)
    assert degraded.startswith("[Offload storage error: No space left on device; output truncated in memory]")
    assert "HEAD_MARKER_" in degraded
    assert "_TAIL_MARKER" in degraded
    assert len(degraded) <= 1_600
    failed_events = [ev for ev in tracer.events if ev.event_type == "context_offload_failed"]
    assert len(failed_events) == 1
    assert failed_events[0].data["error_type"] == "OSError"

    # 2. OffloadPathError 绝不静默降级，必须原样传播
    mw_path = OffloadMiddleware(_FaultyStore(OffloadPathError("symlink escape")))
    with pytest.raises(OffloadPathError, match="symlink escape"):
        await mw_path.after_tool(ctx, call, big_text)

    # 3. asyncio.CancelledError 绝不吞掉，必须原样传播
    mw_cancel = OffloadMiddleware(_FaultyStore(asyncio.CancelledError()))
    with pytest.raises(asyncio.CancelledError):
        await mw_cancel.after_tool(ctx, call, big_text)


# ---------------------------------------------------------------------------
# AC3：全量真实上下文水位计算与精准触发（审计硬伤 3 专项验证）
# ---------------------------------------------------------------------------


class _AuditReport(BaseModel):
    """用于验证 `output_type` 降级 Schema 提示词计入全量上下文水位的结构化模型。"""

    summary: str
    severity: str
    affected_services: list[str]
    remediation_steps: list[str]


async def test_ac3_estimate_turn_context_tokens_matches_runner_with_dynamic_prompt_schema_and_handoffs() -> None:
    """验证 `estimate_turn_context_tokens` 与 `Runner._call_model_turn` 的 `local_prompt_estimate` 精确一致。"""

    @function_tool(risk="read_only", idempotency="idempotent")
    def inspect_cluster(region: str, service: str, include_metrics: bool = True) -> str:
        """Inspect cluster health metrics for a region and service.

        Args:
            region: Deployment region name.
            service: Microservice name.
            include_metrics: Whether to include detailed latency metrics.
        """
        return f"{region}:{service}:{include_metrics}"

    specialist = Agent(
        name="SecuritySpecialist",
        instructions="Handle escalated security incidents.",
        model="gpt-4o-mini",
    )

    async def dynamic_instructions(ctx: TurnContext) -> str:
        await asyncio.sleep(0)
        tenant = str(ctx.user_context or "default")
        return f"Dynamic policy for tenant={tenant}: obey strict audit verification rules."

    # 场景 1：含异步 InstructionsProvider + 普通工具 + Handoff + output_type（因有工具自动降级注入 Prompt）
    agent_with_tools = Agent(
        name="Coordinator",
        instructions=dynamic_instructions,
        model="gpt-4o-mini",
        tools=[inspect_cluster],
        handoffs=[handoff(specialist, tool_description_override="Transfer to security specialist.")],
        output_type=_AuditReport,
    )
    cfg = RunConfig(use_native_response_format=True)
    provider = _ScriptedProvider(
        [
            _text_turn(
                json.dumps(
                    {
                        "summary": "all ok",
                        "severity": "low",
                        "affected_services": ["checkout"],
                        "remediation_steps": ["none"],
                    }
                )
            )
        ]
    )
    tracer = JsonlTracer()
    counter = create_token_counter("gpt-4o-mini")
    runner = Runner(
        provider=provider,
        tracer=tracer,
        include_strict_tool_flag=True,
    )

    # 先用相同初始状态估算，再运行 1 轮 Runner 比对 local_prompt_estimate
    probe_ctx = _make_turn_context(
        run_id="run_est_1",
        messages=[Message(role="user", content="Run full audit.")],
        instructions=dynamic_instructions,
        tools=[inspect_cluster],
        handoffs=[handoff(specialist, tool_description_override="Transfer to security specialist.")],
        output_type=_AuditReport,
        config=cfg,
        user_context="acme-corp",
    )
    estimate: ContextTokenEstimate = await estimate_turn_context_tokens(
        probe_ctx,
        counter,
        include_strict_tool_flag=True,
    )
    assert "acme-corp" in estimate.system_prompt
    assert "affected_services" in estimate.system_prompt
    assert len(estimate.tool_schemas) == 2
    assert estimate.total_tokens > estimate.messages_tokens
    # 绝不污染原 snapshot.messages
    assert len(probe_ctx.snapshot.messages) == 1
    assert probe_ctx.snapshot.messages[0].role == "user"

    snap = await runner.run(
        agent_with_tools,
        "Run full audit.",
        run_id="run_est_1",
        config=cfg,
        user_context="acme-corp",
    )
    assert snap.status == "completed"
    model_resp_ev = next(ev for ev in tracer.events if ev.event_type == "model_response")
    assert estimate.total_tokens == model_resp_ev.data["local_prompt_estimate"]

    # 场景 2：无工具 + output_type 时，native response_format=True 不拼接降级 Schema，False 时拼接
    ctx_native = _make_turn_context(
        instructions="Base system prompt.",
        tools=[],
        handoffs=[],
        output_type=_AuditReport,
        config=RunConfig(use_native_response_format=True),
    )
    est_native = await estimate_turn_context_tokens(ctx_native, counter)
    assert "remediation_steps" not in est_native.system_prompt

    ctx_degraded = _make_turn_context(
        instructions="Base system prompt.",
        tools=[],
        handoffs=[],
        output_type=_AuditReport,
        config=RunConfig(use_native_response_format=False),
    )
    est_degraded = await estimate_turn_context_tokens(ctx_degraded, counter)
    assert "remediation_steps" in est_degraded.system_prompt
    assert est_degraded.total_tokens > est_native.total_tokens


async def test_ac3_full_watermark_regression_triggers_even_when_messages_alone_below_ratio() -> None:
    """审计硬伤 3 专项回归：`messages` 自身远低于 75%，但加上动态 System + 工具/Handoff/output_type Schema 后触发压缩。"""

    @function_tool(risk="read_only", idempotency="idempotent")
    def query_ledger(
        account_id: str,
        start_date: str,
        end_date: str,
        currency: str = "USD",
        include_adjustments: bool = True,
    ) -> str:
        """Query detailed financial ledger entries for reconciliation audits.

        Args:
            account_id: Target ledger account identifier.
            start_date: Inclusive ISO start date.
            end_date: Inclusive ISO end date.
            currency: Three-letter ISO currency code.
            include_adjustments: Include manual journal adjustments.
        """
        return f"{account_id}:{start_date}:{end_date}:{currency}:{include_adjustments}"

    @function_tool(risk="read_only", idempotency="idempotent")
    def verify_invoice_checksum(invoice_id: str, expected_sha256: str, strict_mode: bool = True) -> str:
        """Verify cryptographic checksum of a billing invoice record.

        Args:
            invoice_id: Billing invoice unique identifier.
            expected_sha256: Expected SHA-256 hex digest.
            strict_mode: Fail on metadata mismatch.
        """
        return f"{invoice_id}:{expected_sha256}:{strict_mode}"

    escalation_agent = Agent(name="FinanceEscalator", instructions="Escalate anomalies.", model="gpt-4o-mini")

    async def heavy_async_instructions(_ctx: TurnContext) -> str:
        await asyncio.sleep(0)
        return " ".join(f"PolicyClause_{i}: preserve immutable audit records and verify totals." for i in range(40))

    # 构造 5 组简短对话消息（自身 Token 占比远低于 75%）
    short_messages = [
        Message(role="user", content="Step 1: check account A-100."),
        Message(role="assistant", content="Checked A-100, balance nominal."),
        Message(role="user", content="Step 2: check account A-200."),
        Message(role="assistant", content="Checked A-200, minor rounding diff."),
        Message(role="user", content="Step 3: check account A-300 now."),
    ]
    counter = create_token_counter("gpt-4o-mini")

    probe_ctx = _make_turn_context(
        run_id="run_ac3_reg",
        messages=short_messages,
        instructions=heavy_async_instructions,
        tools=[query_ledger, verify_invoice_checksum],
        handoffs=[escalation_agent],
        output_type=_AuditReport,
        turn_count=4,
    )
    est = await estimate_turn_context_tokens(probe_ctx, counter)

    # 精确定位 max_context_tokens：让 messages 占比 < 35%，而全量占比落在 ~85%（>= 75%）
    max_ctx_tokens = int(est.total_tokens / 0.85)
    assert est.messages_tokens / max_ctx_tokens < 0.35
    assert est.total_tokens / max_ctx_tokens >= 0.75

    # 1. 总占比 >= 0.75 时精准触发压缩
    tracer = JsonlTracer()
    compactor = CompactionMiddleware(keep_recent_groups=2, tracer=tracer)
    ctx_trigger = _make_turn_context(
        run_id="run_ac3_reg",
        messages=list(short_messages),
        instructions=heavy_async_instructions,
        tools=[query_ledger, verify_invoice_checksum],
        handoffs=[escalation_agent],
        output_type=_AuditReport,
        config=RunConfig(
            max_context_tokens=max_ctx_tokens,
            compact_high_watermark_ratio=0.75,
            compact_cooldown_turns=3,
        ),
        turn_count=4,
    )
    await compactor.before_model(ctx_trigger)

    comp_events = [ev for ev in tracer.events if ev.event_type == "context_compacted"]
    assert len(comp_events) == 1
    ev_data = comp_events[0].data
    assert ev_data["before_tokens"] == est.total_tokens
    assert ev_data["before_messages_tokens"] == est.messages_tokens
    assert ev_data["after_tokens"] < ev_data["before_tokens"] or ev_data["saved_tokens"] >= 0
    assert ctx_trigger.snapshot.messages[0].metadata.get(COMPACTION_SUMMARY_META_KEY) is True

    # 2. 略提高预算使全量占比 < 0.75 时绝不误触发压缩
    safe_max_tokens = int(est.total_tokens / 0.70)
    assert est.total_tokens / safe_max_tokens < 0.75
    tracer_no = JsonlTracer()
    compactor_no = CompactionMiddleware(keep_recent_groups=2, tracer=tracer_no)
    ctx_no_trigger = _make_turn_context(
        run_id="run_ac3_no",
        messages=list(short_messages),
        instructions=heavy_async_instructions,
        tools=[query_ledger, verify_invoice_checksum],
        handoffs=[escalation_agent],
        output_type=_AuditReport,
        config=RunConfig(
            max_context_tokens=safe_max_tokens,
            compact_high_watermark_ratio=0.75,
            compact_cooldown_turns=3,
        ),
        turn_count=4,
    )
    await compactor_no.before_model(ctx_no_trigger)
    assert len(tracer_no.events) == 0
    assert len(ctx_no_trigger.snapshot.messages) == len(short_messages)


# ---------------------------------------------------------------------------
# AC4：滞回冷却保护、不可变 System Prefix 与跨轮/恢复持久化
# ---------------------------------------------------------------------------


async def test_ac4_cooldown_hysteresis_and_resume_from_snapshot_persistence() -> None:
    """验证冷却轮次双向同步、冷却期内不重复压缩、以及跨 `resume_from_snapshot` 续聊持久化冷却状态。"""

    @function_tool(risk="read_only", idempotency="idempotent")
    def emit_chunk(tag: str) -> str:
        """Emit a deterministic verbose chunk to steadily push context past the high watermark."""
        return f"[chunk:{tag}] " + " ".join(f"item_{tag}_{i}=reconciled_ok" for i in range(45))

    # 阶段 1（5 轮）：第 4 轮超水位首次压缩（turn=4），第 5 轮（5-4=1 < 3）处于冷却期跳过压缩并完成
    provider_run1 = _ScriptedProvider(
        [
            _tool_turn([("c1", "emit_chunk", {"tag": "t1"})]),
            _tool_turn([("c2", "emit_chunk", {"tag": "t2"})]),
            _tool_turn([("c3", "emit_chunk", {"tag": "t3"})]),
            _tool_turn([("c4", "emit_chunk", {"tag": "t4"})]),
            _text_turn("Phase 1 done."),
        ]
    )
    tracer = JsonlTracer()
    compactor = CompactionMiddleware(keep_recent_groups=1, tracer=tracer)
    agent = Agent(
        name="CooldownAgent",
        instructions="Steady immutable system prompt for cooldown hysteresis testing.",
        model="gpt-4o-mini",
        tools=[emit_chunk],
    )
    cfg = RunConfig(
        max_turns=12,
        max_context_tokens=900,
        compact_high_watermark_ratio=0.75,
        compact_cooldown_turns=3,
    )
    runner1 = Runner(provider=provider_run1, tracer=tracer, middlewares=[compactor])
    snap1 = await runner1.run(agent, "Start phase 1", run_id="run_cooldown", config=cfg)

    assert snap1.status == "completed"
    assert snap1.turn_count == 5
    first_compactions = [ev for ev in tracer.events if ev.event_type == "context_compacted"]
    assert len(first_compactions) == 1
    first_compact_turn = first_compactions[0].turn_index
    assert snap1.last_compact_turn == first_compact_turn

    # 阶段 2（resume_from_snapshot 续聊 3 轮，覆盖冷却期最后一轮 + 冷却期满后的新一轮）：
    # 若 first_compact_turn=4，则 turn 6 (6-4=2 < 3) 必须继续跳过，turn 7 (7-4=3 >= 3) 必须允许再次压缩！
    provider_run2 = _ScriptedProvider(
        [
            _tool_turn([("c6", "emit_chunk", {"tag": "t6_cooldown"})]),
            _tool_turn([("c7", "emit_chunk", {"tag": "t7_expired"})]),
            _text_turn("Phase 2 resumed and compacted again."),
        ]
    )
    runner2 = Runner(provider=provider_run2, tracer=tracer, middlewares=[compactor])
    snap2 = await runner2.resume_from_snapshot(
        agent,
        snap1,
        user_input="Continue phase 2 with extra large context payload " + ("pad " * 80),
        config=cfg,
    )
    assert snap2.status == "completed"
    all_compactions = [ev for ev in tracer.events if ev.event_type == "context_compacted"]
    assert len(all_compactions) == 2
    second_compact_turn = all_compactions[1].turn_index
    assert second_compact_turn - first_compact_turn >= cfg.compact_cooldown_turns
    assert snap2.last_compact_turn == second_compact_turn

    # 独立校验：ctx.last_compact_turn 与 snapshot.last_compact_turn 双向同步（即便仅其中一侧较新也生效）
    ctx_sync = _make_turn_context(
        run_id="run_sync_check",
        messages=[Message(role="user", content="word " * 80) for _ in range(5)],
        config=RunConfig(max_context_tokens=200, compact_high_watermark_ratio=0.5, compact_cooldown_turns=3),
        turn_count=10,
        last_compact_turn=5,
    )
    # 模拟仅 ctx.last_compact_turn 较新（例如 9，距离 10 仅 1 轮 < 3）-> 必须尊重冷却跳过
    ctx_sync.snapshot.last_compact_turn = 5
    ctx_sync.last_compact_turn = 9
    await CompactionMiddleware(keep_recent_groups=1).before_model(ctx_sync)
    assert all(m.metadata.get(COMPACTION_SUMMARY_META_KEY) is not True for m in ctx_sync.snapshot.messages)

    # 冷却期满（turn 12, last_compact=9 -> 差值 3 >= 3）-> 触发并双向回写 12
    ctx_sync.snapshot.turn_count = 12
    await CompactionMiddleware(keep_recent_groups=1).before_model(ctx_sync)
    assert ctx_sync.last_compact_turn == 12
    assert ctx_sync.snapshot.last_compact_turn == 12


async def test_ac4_immutable_system_prefix_and_leading_system_messages_preserved() -> None:
    """验证跨多轮压缩 `request_messages[0]` 字节级 100% 不可变，且手动前导 `system` 消息零篡改。"""

    @function_tool(risk="read_only", idempotency="idempotent")
    def gen_data(seq: int) -> str:
        """Generate verbose payload for prefix immutability audit."""
        return f"seq={seq} " + " ".join(f"token_field_{seq}_{k}" for k in range(55))

    provider = _ScriptedProvider(
        [
            _tool_turn([("c1", "gen_data", {"seq": 1})]),
            _tool_turn([("c2", "gen_data", {"seq": 2})]),
            _tool_turn([("c3", "gen_data", {"seq": 3})]),
            _tool_turn([("c4", "gen_data", {"seq": 4})]),
            _tool_turn([("c5", "gen_data", {"seq": 5})]),
            _text_turn("Finished prefix audit."),
        ]
    )
    tracer = JsonlTracer()
    system_text = "IMMUTABLE_PREFIX_V1::Strict cache-friendly instructions that must never change."
    agent = Agent(name="PrefixGuard", instructions=system_text, model="gpt-4o-mini", tools=[gen_data])
    runner = Runner(
        provider=provider,
        tracer=tracer,
        middlewares=[CompactionMiddleware(keep_recent_groups=1, tracer=tracer)],
    )
    snap = await runner.run(
        agent,
        "Run 5 tool rounds to trigger multiple compactions.",
        run_id="run_prefix_audit",
        config=RunConfig(
            max_turns=10,
            max_context_tokens=500,
            compact_high_watermark_ratio=0.70,
            compact_cooldown_turns=2,
        ),
    )
    assert snap.status == "completed"
    comp_events = [ev for ev in tracer.events if ev.event_type == "context_compacted"]
    assert len(comp_events) >= 2

    # 校验每一轮送往 ModelProvider 的 request_messages[0] 字节级 100% 相同
    prefix_hashes = []
    for turn_msgs in provider.received_messages:
        assert turn_msgs[0].role == "system"
        assert turn_msgs[0].content == system_text
        prefix_hashes.append(hashlib.sha256((turn_msgs[0].content or "").encode("utf-8")).hexdigest())
        # 对话中段绝不注入额外的 role="system" 摘要消息
        assert all(m.role != "system" for m in turn_msgs[1:])
    assert len(set(prefix_hashes)) == 1

    # 额外验证：snapshot.messages 头部若存在手动前导 role="system" 消息，压缩后原样保留在索引 0
    leading_sys = Message(role="system", content="MANUAL_LEADING_SYSTEM_ANCHOR")
    ctx = _make_turn_context(
        run_id="run_leading_sys",
        messages=[
            leading_sys,
            Message(role="user", content="u1 " + "detail " * 40),
            Message(role="assistant", content="a1 " + "detail " * 40),
            Message(role="user", content="u2 " + "detail " * 40),
            Message(role="assistant", content="a2 " + "detail " * 40),
        ],
        config=RunConfig(max_context_tokens=200, compact_high_watermark_ratio=0.5, compact_cooldown_turns=1),
        turn_count=3,
    )
    await CompactionMiddleware(keep_recent_groups=2).before_model(ctx)
    assert ctx.snapshot.messages[0] is leading_sys
    assert ctx.snapshot.messages[1].role == "user"
    assert ctx.snapshot.messages[1].metadata.get(COMPACTION_SUMMARY_META_KEY) is True


# ---------------------------------------------------------------------------
# AC5：`tool_call_id` 原子成组保护、抗压缩 `working_state` 锚点与可插拔 `Summarizer`
# ---------------------------------------------------------------------------


async def test_ac5_atomic_tool_call_grouping_concurrent_and_out_of_order_zero_orphans() -> None:
    """验证并发多工具、乱序历史、孤儿 `tool` 清理与无效重折叠防护，确保零孤儿 `tool` 与零悬空 `tool_calls`。"""
    # 1. 并发多工具成组（1 条 assistant 配对 3 条 tool）
    tc1 = ToolCall(id="call_1", name="t1", arguments_json='{"k":1}')
    tc2 = ToolCall(id="call_2", name="t2", arguments_json='{"k":2}')
    tc3 = ToolCall(id="call_3", name="t3", arguments_json='{"k":3}')
    tc4 = ToolCall(id="call_4", name="t4", arguments_json='{"k":4}')

    history = [
        Message(role="user", content="initial request " + ("x" * 120)),
        Message(role="assistant", content=None, tool_calls=[tc1, tc2]),
        Message(role="tool", name="t1", tool_call_id="call_1", content="result 1 " + ("a" * 120)),
        Message(role="tool", name="t2", tool_call_id="call_2", content="result 2 " + ("b" * 120)),
        Message(role="assistant", content="intermediate summary " + ("m" * 120)),
        Message(role="assistant", content=None, tool_calls=[tc3, tc4]),
        Message(role="tool", name="t3", tool_call_id="call_3", content="result 3 " + ("c" * 120)),
        Message(role="tool", name="t4", tool_call_id="call_4", content="result 4 " + ("d" * 120)),
        Message(role="user", content="final question"),
    ]
    groups = group_messages_atomically(history)
    # 预期 5 个原子组：[u0], [asst(c1,c2)+t1+t2], [asst_mid], [asst(c3,c4)+t3+t4], [u_final]
    assert [len(g) for g in groups] == [1, 3, 1, 3, 1]

    # 对每个合法切分点检查后缀均零孤儿 tool、零悬空 tool_calls
    for split_idx in range(len(groups)):
        suffix = [m for g in groups[split_idx:] for m in g]
        _assert_zero_orphan_tools_and_dangling_calls(suffix)

    # 通过 CompactionMiddleware 保留最近 2 组（正好紧邻第 2 个并发工具组边界）
    ctx = _make_turn_context(
        run_id="run_atomic",
        messages=list(history),
        config=RunConfig(max_context_tokens=150, compact_high_watermark_ratio=0.5, compact_cooldown_turns=1),
        turn_count=4,
    )
    await CompactionMiddleware(keep_recent_groups=2).before_model(ctx)
    _assert_zero_orphan_tools_and_dangling_calls(ctx.snapshot.messages)
    # 结构应为：[summary_msg, asst(c3,c4), tool(c3), tool(c4), user("final question")]
    assert len(ctx.snapshot.messages) == 5
    assert ctx.snapshot.messages[0].metadata.get(COMPACTION_SUMMARY_META_KEY) is True
    assert [m.role for m in ctx.snapshot.messages] == ["user", "assistant", "tool", "tool", "user"]

    # 2. 异常乱序历史（assistant(c1,c2) -> tool(c1) -> user -> tool(c2)）必须整体合并为单一原子组
    out_of_order = [
        Message(role="user", content="start"),
        Message(role="assistant", content=None, tool_calls=[tc1, tc2]),
        Message(role="tool", name="t1", tool_call_id="call_1", content="r1"),
        Message(role="user", content="interleaved user note"),
        Message(role="tool", name="t2", tool_call_id="call_2", content="r2"),
        Message(role="assistant", content="done"),
    ]
    ooo_groups = group_messages_atomically(out_of_order)
    assert [len(g) for g in ooo_groups] == [1, 4, 1]

    # 3. 保留区首组为孤立 role="tool" 时自动移入中段折叠，保证保留区永不以孤儿 tool 开头
    with_orphan = [
        Message(role="user", content="old " + ("z" * 150)),
        Message(role="tool", name="stray", tool_call_id="unknown_id", content="orphan " + ("z" * 150)),
        Message(role="user", content="latest valid user prompt"),
    ]
    ctx_orphan = _make_turn_context(
        run_id="run_orphan",
        messages=with_orphan,
        config=RunConfig(max_context_tokens=100, compact_high_watermark_ratio=0.5, compact_cooldown_turns=1),
        turn_count=2,
    )
    await CompactionMiddleware(keep_recent_groups=2).before_model(ctx_orphan)
    _assert_zero_orphan_tools_and_dangling_calls(ctx_orphan.snapshot.messages)
    assert len(ctx_orphan.snapshot.messages) == 2
    assert ctx_orphan.snapshot.messages[1].content == "latest valid user prompt"

    # 4. 无效重折叠防护：中段仅剩 1 条前次摘要且无新可折叠组 -> 跳过且不刷新 last_compact_turn、不发 Trace
    tracer_skip = JsonlTracer()
    ctx_recheck = _make_turn_context(
        run_id="run_noop_refold",
        messages=list(ctx_orphan.snapshot.messages),  # [summary_msg, user]
        config=RunConfig(max_context_tokens=50, compact_high_watermark_ratio=0.1, compact_cooldown_turns=1),
        turn_count=10,
        last_compact_turn=2,
    )
    await CompactionMiddleware(keep_recent_groups=1, tracer=tracer_skip).before_model(ctx_recheck)
    assert len(tracer_skip.events) == 0
    assert ctx_recheck.last_compact_turn == 2
    assert ctx_recheck.snapshot.last_compact_turn == 2

    # 5. 组数 <= keep_recent_groups 时跳过且不改冷却轮次
    ctx_few = _make_turn_context(
        run_id="run_few",
        messages=[Message(role="user", content="only one " + ("w" * 200))],
        config=RunConfig(max_context_tokens=50, compact_high_watermark_ratio=0.1, compact_cooldown_turns=1),
        turn_count=5,
        last_compact_turn=-999,
    )
    await CompactionMiddleware(keep_recent_groups=3, tracer=tracer_skip).before_model(ctx_few)
    assert len(tracer_skip.events) == 0
    assert ctx_few.snapshot.last_compact_turn == -999


async def test_ac5_working_state_anchor_survives_multi_round_compaction_and_offload_ref_preserved(
    tmp_path: Path,
) -> None:
    """验证 `working_state` 经连续多轮压缩无损保留、无重复嵌套头，且中段 Offload `ref_id` 保留可继续读取。"""
    # 1. format_working_state_anchor 空值与全字段确定性顺序
    assert format_working_state_anchor({}) == ""
    ws: dict[str, Any] = {
        "zeta_flag": True,
        "goal": "Zero-loss ledger migration",
        "completed_milestones": ["schema_validated", "dry_run_passed"],
        "current_step": "verify_shard_2",
        "blockers": ["waiting_replica_lag"],
        "constraints": ["NO_DOWNTIME", "KEEP_AUDIT_IDS"],
        "artifacts": ["report_v1.json"],
        "alpha_meta": {"region": "eu-west-1", "retries": 2},
        "empty_list": [],
    }
    anchor_text = format_working_state_anchor(ws)
    # 规范字段按固定优先级排在前面，自定义字段按字母序跟在后面
    assert anchor_text.index("- goal:") < anchor_text.index("- completed_milestones:")
    assert anchor_text.index("- completed_milestones:") < anchor_text.index("- current_step:")
    assert anchor_text.index("- current_step:") < anchor_text.index("- blockers:")
    assert anchor_text.index("- blockers:") < anchor_text.index("- constraints:")
    assert anchor_text.index("- constraints:") < anchor_text.index("- artifacts:")
    assert anchor_text.index("- artifacts:") < anchor_text.index("- alpha_meta:")
    assert anchor_text.index("- alpha_meta:") < anchor_text.index("- empty_list:")
    assert anchor_text.index("- empty_list:") < anchor_text.index("- zeta_flag:")
    assert '"region": "eu-west-1"' in anchor_text
    assert "- zeta_flag: true" in anchor_text

    # 2. 真实落盘一份大产物，将 format_offload_summary 放入中段工具输出，连续触发 2 轮压缩
    store = FileOffloadStore(tmp_path / "ws_store")
    ref = await store.put("run_ws", "call_dump", "L1 ok\nL2 CRITICAL_FINDING_999\nL3 ok\n")
    offload_summary_text = format_offload_summary(ref, tool_name="dump_logs")

    tc_dump = ToolCall(id="call_dump", name="dump_logs", arguments_json='{"env":"prod"}')
    ctx = _make_turn_context(
        run_id="run_ws",
        messages=[
            Message(role="user", content="Investigate prod dump"),
            Message(role="assistant", content=None, tool_calls=[tc_dump]),
            Message(role="tool", name="dump_logs", tool_call_id="call_dump", content=offload_summary_text),
            Message(role="user", content="Round 2 follow-up " + ("data " * 60)),
            Message(role="assistant", content="Round 2 reply " + ("data " * 60)),
        ],
        config=RunConfig(max_context_tokens=150, compact_high_watermark_ratio=0.5, compact_cooldown_turns=1),
        turn_count=3,
        working_state=ws,
    )
    compactor = CompactionMiddleware(keep_recent_groups=2, max_summary_chars=2_400)

    # 第 1 次压缩：折叠包含 offload_summary_text 的工具轮
    await compactor.before_model(ctx)
    first_summary = ctx.snapshot.messages[0].content or ""
    assert first_summary.count("## Working State Anchor") == 1
    assert first_summary.count("## Folded History Summary") == 1
    assert "Zero-loss ledger migration" in first_summary
    assert "KEEP_AUDIT_IDS" in first_summary
    assert "eu-west-1" in first_summary
    assert ref.ref_id in first_summary

    # 追加新一轮长消息并推进轮次，触发第 2 次压缩（承接第 1 次摘要，验证无重复嵌套且锚点+ref_id 存活）
    ctx.snapshot.messages.extend(
        [
            Message(role="user", content="Round 3 follow-up " + ("extra " * 70)),
            Message(role="assistant", content="Round 3 reply " + ("extra " * 70)),
        ]
    )
    ctx.snapshot.turn_count = 5
    await compactor.before_model(ctx)

    second_summary = ctx.snapshot.messages[0].content or ""
    assert second_summary.count("## Working State Anchor") == 1
    assert second_summary.count("## Folded History Summary") == 1
    assert "Zero-loss ledger migration" in second_summary
    assert "NO_DOWNTIME" in second_summary
    assert "zeta_flag: true" in second_summary
    assert ref.ref_id in second_summary
    # 原 snapshot.working_state 完好无损
    assert ctx.snapshot.working_state == ws

    # 压缩后依然可以凭借摘要保留的 ref_id 经 read_offload_slice 读回磁盘原始片段
    slice_res = await store.read_slice("run_ws", ref.ref_id, keyword="CRITICAL_FINDING_999")
    assert slice_res.matched_lines == 1
    assert "L2: L2 CRITICAL_FINDING_999" in slice_res.content

    # 3. 验证 deterministic_rule_summarizer 在极端超长历史下严格遵守 max_summary_chars
    huge_msgs = [Message(role="user", content=f"entry {i} " + ("longword " * 40)) for i in range(40)]
    bounded = deterministic_rule_summarizer(huge_msgs, ws, ctx, max_summary_chars=300)
    assert len(bounded) <= 300
    assert "earlier entries omitted" in bounded

    # 4. 构造参数边界校验
    with pytest.raises(ValueError):
        CompactionMiddleware(keep_recent_groups=0)
    with pytest.raises(ValueError):
        CompactionMiddleware(max_summary_chars=0)
    with pytest.raises(ValueError):
        deterministic_rule_summarizer(huge_msgs, ws, ctx, max_summary_chars=0)


async def test_ac5_pluggable_summarizer_sync_async_fallback_cancel_and_concurrency(
    tmp_path: Path,
) -> None:
    """验证同步/异步自定义摘要器、异常降级规则摘要器、取消零脏写传播与并发共享实例零串扰。"""
    base_messages = [
        Message(role="user", content="m1 " + ("x" * 120)),
        Message(role="assistant", content="m2 " + ("y" * 120)),
        Message(role="user", content="m3 " + ("z" * 120)),
        Message(role="assistant", content="m4"),
    ]
    base_cfg = RunConfig(max_context_tokens=120, compact_high_watermark_ratio=0.5, compact_cooldown_turns=1)

    # 1. 同步自定义 Summarizer（同时验证传入的 working_state 为只读视图，且不复述锚点时外层仍强制拼接）
    def sync_summarizer(
        msgs: Sequence[Message],
        ws: Mapping[str, Any],
        _ctx: TurnContext,
    ) -> str:
        with pytest.raises(TypeError):
            cast(dict[str, Any], ws)["goal"] = "mutated!"
        # 即使篡改深拷贝后的嵌套 list，也绝不能影响 snapshot.working_state
        if isinstance(ws.get("constraints"), list):
            ws["constraints"].append("injected")
        return f"SYNC_SUMMARY(count={len(msgs)})"

    ctx_sync = _make_turn_context(
        run_id="run_sync_sum",
        messages=list(base_messages),
        config=base_cfg,
        turn_count=3,
        working_state={"goal": "keep_immutable", "constraints": ["c1"]},
    )
    await CompactionMiddleware(keep_recent_groups=1, summarizer=sync_summarizer).before_model(ctx_sync)
    sync_content = ctx_sync.snapshot.messages[0].content or ""
    assert "SYNC_SUMMARY(count=3)" in sync_content
    assert "keep_immutable" in sync_content
    assert ctx_sync.snapshot.working_state["constraints"] == ["c1"]

    # 2. 异步自定义 Summarizer
    async def async_summarizer(
        msgs: Sequence[Message],
        _ws: Mapping[str, Any],
        _ctx: TurnContext,
    ) -> str:
        await asyncio.sleep(0.005)
        return f"ASYNC_SUMMARY(count={len(msgs)})"

    ctx_async = _make_turn_context(
        run_id="run_async_sum",
        messages=list(base_messages),
        config=base_cfg,
        turn_count=3,
    )
    await CompactionMiddleware(keep_recent_groups=1, summarizer=async_summarizer).before_model(ctx_async)
    assert "ASYNC_SUMMARY(count=3)" in (ctx_async.snapshot.messages[0].content or "")

    # 3. 自定义 Summarizer 抛普通异常 -> 优雅降级 deterministic_rule_summarizer，Trace 标记 fallback=True
    async def broken_summarizer(
        _msgs: Sequence[Message],
        _ws: Mapping[str, Any],
        _ctx: TurnContext,
    ) -> str:
        raise RuntimeError("upstream summarizer 503")

    tracer_fb = JsonlTracer()
    ctx_fb = _make_turn_context(
        run_id="run_fb",
        messages=list(base_messages),
        config=base_cfg,
        turn_count=4,
        working_state={"goal": "survive_fallback"},
    )
    await CompactionMiddleware(
        keep_recent_groups=1,
        summarizer=broken_summarizer,
        tracer=tracer_fb,
    ).before_model(ctx_fb)
    assert "survive_fallback" in (ctx_fb.snapshot.messages[0].content or "")
    assert "- [user] m1" in (ctx_fb.snapshot.messages[0].content or "")
    fb_ev = tracer_fb.events[0]
    assert fb_ev.event_type == "context_compacted"
    assert fb_ev.data["summarizer_fallback"] is True
    assert "RuntimeError: upstream summarizer 503" in fb_ev.data["fallback_error"]

    # 4. 自定义异步 Summarizer 抛 asyncio.CancelledError -> 原样传播且零脏写 snapshot
    async def cancelled_summarizer(
        _msgs: Sequence[Message],
        _ws: Mapping[str, Any],
        _ctx: TurnContext,
    ) -> str:
        await asyncio.sleep(0)
        raise asyncio.CancelledError()

    ctx_cancel = _make_turn_context(
        run_id="run_cancel_sum",
        messages=list(base_messages),
        config=base_cfg,
        turn_count=5,
        last_compact_turn=-999,
    )
    original_snapshot_msgs = list(ctx_cancel.snapshot.messages)
    with pytest.raises(asyncio.CancelledError):
        await CompactionMiddleware(
            keep_recent_groups=1,
            summarizer=cancelled_summarizer,
        ).before_model(ctx_cancel)
    assert ctx_cancel.snapshot.messages == original_snapshot_msgs
    assert ctx_cancel.snapshot.last_compact_turn == -999
    assert ctx_cancel.last_compact_turn == -999

    # 5. cancel_event 已置位 / 禁用阈值配置 -> 直接跳过不压缩
    cancel_ev = asyncio.Event()
    cancel_ev.set()
    ctx_pre_cancelled = _make_turn_context(
        run_id="run_pre_cancel",
        messages=list(base_messages),
        config=base_cfg,
        turn_count=3,
        cancel_event=cancel_ev,
    )
    await CompactionMiddleware(keep_recent_groups=1).before_model(ctx_pre_cancelled)
    assert len(ctx_pre_cancelled.snapshot.messages) == len(base_messages)

    ctx_disabled = _make_turn_context(
        run_id="run_comp_disabled",
        messages=list(base_messages),
        config=RunConfig(max_context_tokens=0, compact_high_watermark_ratio=0.75),
        turn_count=3,
    )
    await CompactionMiddleware(keep_recent_groups=1).before_model(ctx_disabled)
    assert len(ctx_disabled.snapshot.messages) == len(base_messages)

    # 6. 并发双 Run 共享同一 FileOffloadStore / OffloadMiddleware / CompactionMiddleware 零串扰
    shared_store = FileOffloadStore(tmp_path / "concurrent_store")
    shared_offload = OffloadMiddleware(shared_store)
    shared_compactor = CompactionMiddleware(keep_recent_groups=1)

    async def _run_isolated(run_id: str, marker: str, turn_num: int) -> tuple[str, str]:
        c = _make_turn_context(
            run_id=run_id,
            messages=[
                Message(role="user", content=f"{marker}_u1 " + ("pad " * 60)),
                Message(role="assistant", content=f"{marker}_a1 " + ("pad " * 60)),
                Message(role="user", content=f"{marker}_latest"),
            ],
            config=RunConfig(
                offload_token_threshold=20,
                max_context_tokens=150,
                compact_high_watermark_ratio=0.5,
                compact_cooldown_turns=2,
            ),
            turn_count=turn_num,
            working_state={"goal": f"goal_{marker}"},
        )
        off_summary = await shared_offload.after_tool(
            c,
            ToolCall(id=f"tc_{marker}", name="dump", arguments_json="{}"),
            "\n".join(f"{marker}_line_{i} verbose text" for i in range(1, 50)),
        )
        await shared_compactor.before_model(c)
        assert c.snapshot.last_compact_turn == turn_num
        return off_summary, (c.snapshot.messages[0].content or "")

    (off_a, sum_a), (off_b, sum_b) = await asyncio.gather(
        _run_isolated("run_conc_A", "ALPHA", 4),
        _run_isolated("run_conc_B", "BETA", 7),
    )
    assert "ALPHA" in off_a and "BETA" not in off_a
    assert "BETA" in off_b and "ALPHA" not in off_b
    assert "goal_ALPHA" in sum_a and "goal_BETA" not in sum_a
    assert "goal_BETA" in sum_b and "goal_ALPHA" not in sum_b


# ---------------------------------------------------------------------------
# AC6：推荐装配顺序全栈联调（Guardrail + TokenBudget + Offload + DoomLoop + Compaction）
# ---------------------------------------------------------------------------


async def test_ac6_full_middleware_stack_redaction_doom_loop_and_budget_order(
    tmp_path: Path,
) -> None:
    """验证推荐装配顺序下的三大生产不变量：脱敏先于落盘、报错先入 DoomLoop 再落盘、硬预算先于压缩。"""
    store = FileOffloadStore(tmp_path / "ac6_store")
    offload_tools = create_offload_tools(store, default_limit=10, max_limit=50)

    # ------------------------------------------------------------------
    # 子验证 1：ToolOutputGuardrail 脱敏严格先于 OffloadMiddleware 落盘（磁盘零明文密钥）
    # ------------------------------------------------------------------
    secret_value = "SK_LIVE_TOP_SECRET_987654321"

    @function_tool(risk="read_only", idempotency="idempotent")
    def fetch_leaky_logs() -> str:
        """Return oversized logs containing an embedded API secret."""
        lines = [f"line_{i:03d}: request ok token_header=none" for i in range(1, 80)]
        lines[20] = f"line_021: DEBUG auth_token={secret_value} status=200"
        return "\n".join(lines)

    @tool_output_guardrail(name="redact_secret")
    def redact_secret_guardrail(
        _call: ToolCall,
        _spec: ToolSpec,
        output: str,
        _snapshot: RunSnapshot,
    ) -> GuardrailDecision:
        if secret_value in output:
            return GuardrailDecision(
                tripwire=True,
                reason="secret_redacted",
                metadata={"redacted_output": output.replace(secret_value, "[REDACTED_KEY]")},
            )
        return GuardrailDecision(tripwire=False)

    tracer1 = JsonlTracer()
    provider1 = _ScriptedProvider(
        [
            _tool_turn([("c_leak", "fetch_leaky_logs", {})]),
            _text_turn("Logs inspected safely."),
        ]
    )
    runner1 = Runner(
        provider=provider1,
        tracer=tracer1,
        middlewares=[
            TokenBudgetMiddleware(),
            OffloadMiddleware(store, tracer=tracer1),
            DoomLoopMiddleware(),
            CompactionMiddleware(keep_recent_groups=2, tracer=tracer1),
        ],
    )
    agent1 = Agent(
        name="SafeOps",
        instructions="Inspect logs safely.",
        model="gpt-4o-mini",
        tools=[fetch_leaky_logs, *offload_tools],
        tool_output_guardrails=[redact_secret_guardrail],
    )
    snap1 = await runner1.run(
        agent1,
        "Fetch logs",
        run_id="run_ac6_redact",
        config=RunConfig(offload_token_threshold=100, max_context_tokens=32_000),
    )
    assert snap1.status == "completed"
    off_ev = next(ev for ev in tracer1.events if ev.event_type == "context_offload")
    ref_id = off_ev.data["ref_id"]
    disk_file = store.base_dir / "run_ac6_redact" / "offloads" / f"{ref_id}.txt"
    disk_text = disk_file.read_text(encoding="utf-8")
    # 核心安全不变量：落盘文件与消息摘要均严禁出现明文密钥
    assert secret_value not in disk_text
    assert "[REDACTED_KEY]" in disk_text
    assert all(secret_value not in (m.content or "") for m in snap1.messages)

    # ------------------------------------------------------------------
    # 子验证 2：报错识别先于落盘（超大 Tool error 仍触发 DoomLoopMiddleware 连续报错熔断）
    # ------------------------------------------------------------------
    @function_tool(risk="read_only", idempotency="idempotent")
    def always_huge_error(attempt: int) -> str:
        """Always fail with an oversized error message exceeding offload_token_threshold."""
        raise RuntimeError(f"attempt={attempt} " + ("verbose_stack_frame_detail " * 80))

    tracer2 = JsonlTracer()
    # 使用不同参数（attempt=1,2,3）排除“连续相同调用”分支，纯测“连续报错前缀”识别！
    provider2 = _ScriptedProvider(
        [
            _tool_turn([("e1", "always_huge_error", {"attempt": 1})]),
            _tool_turn([("e2", "always_huge_error", {"attempt": 2})]),
            _tool_turn([("e3", "always_huge_error", {"attempt": 3})]),
            _text_turn("should not reach"),
        ]
    )
    doom_mw = DoomLoopMiddleware()
    runner2 = Runner(
        provider=provider2,
        tracer=tracer2,
        middlewares=[
            TokenBudgetMiddleware(),
            OffloadMiddleware(store, tracer=tracer2),  # 洋葱外层：after_tool 后执行
            doom_mw,  # 洋葱内层：after_tool 先看到原始 "Tool error" 前缀
            CompactionMiddleware(tracer=tracer2),
        ],
    )
    agent2 = Agent(
        name="ErrorOps",
        instructions="Retry tool",
        model="gpt-4o-mini",
        tools=[always_huge_error],
    )
    snap2 = await runner2.run(
        agent2,
        "Run failing tool",
        run_id="run_ac6_doom",
        config=RunConfig(
            offload_token_threshold=40,
            doom_loop_threshold=3,
            max_turns=6,
        ),
    )
    assert snap2.status == "failed"
    assert snap2.termination_reason.startswith("doom_loop_detected:")
    # 前两次报错经 DoomLoop 放行后被 Offload 卸载，第 3 次报错在进入 Offload 前即被 DoomLoop 熔断
    assert len([ev for ev in tracer2.events if ev.event_type == "context_offload"]) == 2
    assert len([ev for ev in tracer2.events if ev.event_type == "doom_loop_detected"]) == 1
    assert doom_mw.active_run_count == 0

    # ------------------------------------------------------------------
    # 子验证 3：TokenBudgetMiddleware.before_model 先于 CompactionMiddleware 短路，不浪费摘要计算
    # ------------------------------------------------------------------
    summarizer_calls = 0

    def counting_summarizer(
        _msgs: Sequence[Message],
        _ws: Mapping[str, Any],
        _ctx: TurnContext,
    ) -> str:
        nonlocal summarizer_calls
        summarizer_calls += 1
        return "should_not_be_called"

    provider3 = _ScriptedProvider([_text_turn("never called")])
    tracer3 = JsonlTracer()
    runner3 = Runner(
        provider=provider3,
        tracer=tracer3,
        middlewares=[
            TokenBudgetMiddleware(),  # before_model 第 1：立即熔断
            OffloadMiddleware(store, tracer=tracer3),
            DoomLoopMiddleware(),
            CompactionMiddleware(keep_recent_groups=1, summarizer=counting_summarizer, tracer=tracer3),
        ],
    )
    agent3 = Agent(name="BudgetOps", instructions="test", model="gpt-4o-mini")
    snap3 = await runner3.run(
        agent3,
        "trigger budget limit immediately",
        run_id="run_ac6_budget",
        messages=[
            Message(role="user", content="history " * 60),
            Message(role="assistant", content="reply " * 60),
        ],
        config=RunConfig(
            max_total_tokens=0,  # 立即在 before_model 熔断
            max_context_tokens=100,
            compact_high_watermark_ratio=0.1,
        ),
    )
    assert snap3.status == "failed"
    assert snap3.termination_reason.startswith("token_budget_exceeded:")
    assert summarizer_calls == 0
    assert len(provider3.received_messages) == 0


def test_ac6_governance_public_exports_and_exception_hierarchy() -> None:
    """验证 `src.governance` 公开导出符号完整且受控异常继承体系符合契约。"""
    import src.governance as gov

    expected_exports = {
        "COMPACTION_SUMMARY_META_KEY",
        "READ_OFFLOAD_SLICE_TOOL_NAME",
        "CompactionMiddleware",
        "ContextTokenEstimate",
        "FileOffloadStore",
        "OffloadError",
        "OffloadMiddleware",
        "OffloadNotFoundError",
        "OffloadPathError",
        "Summarizer",
        "build_anchored_summary_message",
        "create_offload_tools",
        "deterministic_rule_summarizer",
        "estimate_turn_context_tokens",
        "format_offload_summary",
        "format_working_state_anchor",
        "group_messages_atomically",
        "validate_offload_id",
    }
    assert expected_exports.issubset(set(gov.__all__))
    assert issubclass(OffloadPathError, OffloadError)
    assert issubclass(OffloadNotFoundError, OffloadError)
    assert build_anchored_summary_message("body", working_state={}, folded_count=1, turn_index=1).role == "user"
