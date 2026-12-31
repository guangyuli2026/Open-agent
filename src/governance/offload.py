"""大工具输出磁盘卸载（Offload）与受控切片检索治理模块。

架构位置与上下游关系：
  - 基于 `src/core/protocols.py` 冻结的 `OffloadStore` / `Middleware` / `TokenCounter` 协议构建，
    无需改动 `src/core/` 或 `src/providers/` 任何核心代码。
  - 上游承接 `Runner` 的工具执行后置链路（在 `ToolOutputGuardrail` 脱敏与 `DoomLoopMiddleware`
    报错识别之后触发 `OffloadMiddleware.after_tool`）；下游通过 `create_offload_tools` 暴露
    只读幂等工具 `read_offload_slice` 供模型按需分页或按关键词拉取落盘片段。

核心设计不变量：
  1. 路径安全与跨 Run 强隔离：所有落盘文件严格限制在 `<base_dir>/<run_id>/offloads/<ref_id>.txt`，
     经正则、Windows 保留设备名、逐级反符号链接/junction 检测与 `is_relative_to` 双重边界防御；
     `read_offload_slice` 从运行时 `ctx.snapshot.run_id` 自动绑定命名空间，LLM Schema 零暴露 `run_id`。
  2. 非阻塞原子 I/O：`put` 与 `read_slice` 均经 `asyncio.to_thread` 卸载至工作线程执行，
     写入采用同目录临时文件 + `os.replace` 原子切换，防止并发读取到半截文件。
  3. 防递归卸载保护：`OffloadMiddleware` 强制跳过 `READ_OFFLOAD_SLICE_TOOL_NAME`，
     确保切片检索工具自身的大文本返回绝不会触发二次卸载死循环。
"""

from __future__ import annotations

import asyncio
import os
import re
import shutil
import stat
import time
import uuid
from collections.abc import Callable
from pathlib import Path

from src.core.exceptions import AgentRuntimeError, ModelBehaviorError
from src.core.hooks import BaseMiddleware
from src.core.protocols import OffloadStore, TokenCounter
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import OffloadRef, SliceResult, ToolCall, ToolSpec, TurnContext
from src.providers.token_counter import TiktokenCounter, create_token_counter

# 切片检索工具固定名称；OffloadMiddleware 默认强制跳过该工具输出以彻底杜绝递归卸载
READ_OFFLOAD_SLICE_TOOL_NAME: str = "read_offload_slice"

# 合法 run_id / ref_id 校验正则：使用 \A...\Z 杜绝末尾换行符绕过，长度严格限制 1..128
_OFFLOAD_ID_RE: re.Pattern[str] = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
# 从 tool_call_id 清洗安全前缀时仅保留的字符集
_REF_PREFIX_STRIP_RE: re.Pattern[str] = re.compile(r"[^A-Za-z0-9_-]+")

# Windows 保留设备名集合（剥离首个 `.` 及后缀后大小写不敏感匹配）
_WINDOWS_RESERVED_STEMS: frozenset[str] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)

# Windows 禁止穿越的重解析点标签（NTFS symlink / directory junction / WSL2 LX symlink）
_WINDOWS_FORBIDDEN_REPARSE_TAGS: frozenset[int] = frozenset(
    {
        0xA000000C,  # IO_REPARSE_TAG_SYMLINK
        0xA0000003,  # IO_REPARSE_TAG_MOUNT_POINT
        0xA000001D,  # IO_REPARSE_TAG_LX_SYMLINK
    }
)

# 磁盘异常降级为内存截断时的输出字符上限，防止基础设施故障反噬上下文窗口
_FALLBACK_TRUNCATE_MAX_CHARS: int = 1_600


class OffloadError(AgentRuntimeError):
    """上下文 Offload 存储、切片检索或路径安全校验受控异常基类。"""


class OffloadPathError(OffloadError):
    """非法的 `run_id` / `ref_id`、路径穿越尝试或符号链接逃逸异常。"""


class OffloadNotFoundError(OffloadError):
    """目标 `ref_id` 在指定 `run_id` 命名空间下不存在时抛出的异常。"""


def validate_offload_id(value: str, *, kind: str = "id") -> str:
    """校验 `run_id` 或 `ref_id` 的路径安全性，合法时原样返回，非法立即抛 `OffloadPathError`。

    强制校验规则：
      1. 必须为非空 `str`，严格匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`（禁止路径分隔符、冒号、空格与 NUL）。
      2. 不得包含 `".."` 子串。
      3. 去除首个 `.` 及其后缀后的大小写不敏感词干不得命中 Windows 设备保留名集合。

    Args:
        value: 待校验的 `run_id` 或 `ref_id` 字符串。
        kind: 用于错误提示的标识类别名（如 `"run_id"`、`"ref_id"`）。

    Returns:
        通过全部安全检查的原始字符串。

    Raises:
        OffloadPathError: 任一路径安全规则不满足时抛出。
    """
    if not isinstance(value, str) or not _OFFLOAD_ID_RE.fullmatch(value):
        raise OffloadPathError(f"Invalid offload {kind}: {value!r}")
    if ".." in value:
        raise OffloadPathError(f"Invalid offload {kind}: {value!r}")
    stem = value.split(".", 1)[0].upper()
    if stem in _WINDOWS_RESERVED_STEMS:
        raise OffloadPathError(f"Invalid offload {kind}: {value!r}")
    return value


def _is_forbidden_link(path: Path) -> bool:
    """检测路径是否为符号链接、Windows 目录联接点（junction）或禁止穿越的重解析点。

    Args:
        path: 待检测的宿主机路径对象。

    Returns:
        命中符号链接、junction 或禁止重解析点返回 `True`；不存在或为普通文件/目录返回 `False`。

    Raises:
        OffloadPathError: `os.lstat` 遭遇权限异常等非不存在错误时 Fail-Closed 抛出。
    """
    if path.is_symlink():
        return True

    is_junction_fn = getattr(path, "is_junction", None)
    if callable(is_junction_fn) and bool(is_junction_fn()):
        return True

    try:
        st = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError as exc:
        raise OffloadPathError(f"Failed to inspect offload path safely for '{path}': {exc}") from exc

    if stat.S_ISLNK(st.st_mode):
        return True

    reparse_tag = getattr(st, "st_reparse_tag", 0)
    return isinstance(reparse_tag, int) and reparse_tag in _WINDOWS_FORBIDDEN_REPARSE_TAGS


def _truncate_head_tail(
    text: str,
    max_chars: int,
    *,
    marker: str = "\n... [truncated] ...\n",
) -> str:
    """将超长文本按头尾对称截断，严格保证返回结果长度不超过 `max_chars`。

    Args:
        text: 原始待截断文本。
        max_chars: 返回文本允许的最大字符数（必须大于 0）。
        marker: 插入头尾片段之间的截断标记文本。

    Returns:
        长度不超过 `max_chars` 的头尾保留字符串。
    """
    if len(text) <= max_chars:
        return text
    if max_chars <= len(marker):
        return text[:max_chars]
    budget = max_chars - len(marker)
    head_budget = (budget + 1) // 2
    tail_budget = budget - head_budget
    if tail_budget > 0:
        return f"{text[:head_budget]}{marker}{text[-tail_budget:]}"
    return f"{text[:head_budget]}{marker}"


def _build_safe_ref_id(tool_call_id: str) -> str:
    """基于 `tool_call_id` 清洗前缀并附加随机 8 位十六进制后缀生成无碰撞安全 `ref_id`。

    Args:
        tool_call_id: 本次工具调用 ID。

    Returns:
        恒满足 `validate_offload_id` 约束的唯一 `ref_id`。
    """
    safe_prefix = _REF_PREFIX_STRIP_RE.sub("", tool_call_id)[:24] or "call"
    ref_id = f"off_{safe_prefix}_{uuid.uuid4().hex[:8]}"
    return validate_offload_id(ref_id, kind="ref_id")


class FileOffloadStore:
    """基于本地文件系统的 `OffloadStore` 实现，按 `run_id` 隔离落盘并提供非阻塞受控切片读取。

    Attributes:
        _base_dir: Offload 存储根路径（各运行隔离在 `<base_dir>/<run_id>/offloads/`）。
        _token_counter: 用于统计落盘文本 Token 数的计数器实例。
        _preview_head_lines: 预览保留的头部行数。
        _preview_tail_lines: 预览保留的尾部行数。
        _preview_max_chars: 预览文本允许的最大字符数上限。
        _max_slice_limit: 单次切片读取允许的最大行数上限。
        _max_slice_chars: 单次切片读取允许的最大字符数上限。
    """

    def __init__(
        self,
        base_dir: str | Path,
        *,
        token_counter: TokenCounter | None = None,
        preview_head_lines: int = 6,
        preview_tail_lines: int = 4,
        preview_max_chars: int = 800,
        max_slice_limit: int = 500,
        max_slice_chars: int = 16_000,
        max_raw_bytes: int | None = 10 * 1024 * 1024,
    ) -> None:
        """初始化本地文件系统 Offload 存储。

        Args:
            base_dir: Offload 根目录路径（支持 `str` 或 `Path`）。
            token_counter: 可选 `TokenCounter`；为 `None` 时默认使用 `TiktokenCounter("o200k_base")`。
            preview_head_lines: 预览保留头部行数，须 `>= 0`。
            preview_tail_lines: 预览保留尾部行数，须 `>= 0`。
            preview_max_chars: 预览字符上限，须 `> 0`。
            max_slice_limit: 单页切片行数硬上限，须 `> 0`。
            max_slice_chars: 单页切片字符数硬上限，须 `> 0`。
            max_raw_bytes: 单条落盘原始输出的最大 UTF-8 字节上限（超限自动头尾截断，`None` 不限）。

        Raises:
            ValueError: 任一数值边界配置非法或 `base_dir` 为空时抛出。
        """
        raw_base = str(base_dir)
        if not raw_base or not raw_base.strip() or "\x00" in raw_base:
            raise ValueError(f"Invalid base_dir: {base_dir!r}")
        if (
            preview_head_lines < 0
            or preview_tail_lines < 0
            or preview_max_chars <= 0
            or max_slice_limit <= 0
            or max_slice_chars <= 0
            or (max_raw_bytes is not None and max_raw_bytes <= 0)
        ):
            raise ValueError(
                "Invalid FileOffloadStore limits: preview_head_lines/preview_tail_lines must be >= 0, "
                "and preview_max_chars/max_slice_limit/max_slice_chars/max_raw_bytes must be > 0."
            )

        self._base_dir: Path = Path(base_dir)
        self._token_counter: TokenCounter = (
            token_counter if token_counter is not None else TiktokenCounter("o200k_base")
        )
        self._preview_head_lines: int = preview_head_lines
        self._preview_tail_lines: int = preview_tail_lines
        self._preview_max_chars: int = preview_max_chars
        self._max_slice_limit: int = max_slice_limit
        self._max_slice_chars: int = max_slice_chars
        self._max_raw_bytes: int | None = max_raw_bytes

    @property
    def base_dir(self) -> Path:
        """返回 Offload 存储根目录 `Path` 对象。"""
        return self._base_dir

    @property
    def token_counter(self) -> TokenCounter:
        """返回用于落盘统计的 `TokenCounter` 实例。"""
        return self._token_counter

    def _resolve_artifact_paths(self, run_id: str, ref_id: str) -> tuple[Path, Path, Path]:
        """校验 `run_id` / `ref_id` 与逐级符号链接逃逸，返回 `(run_dir, offloads_dir, target_path)`。

        Args:
            run_id: 运行唯一标识。
            ref_id: 落盘产物唯一标识。

        Returns:
            三元组 `(run_dir, offloads_dir, target_path)`，保证归属边界严格落在 `base_dir` 内。

        Raises:
            OffloadPathError: ID 非法、任意层级命中符号链接/junction 或解析路径逃逸边界时抛出。
        """
        safe_run_id = validate_offload_id(run_id, kind="run_id")
        safe_ref_id = validate_offload_id(ref_id, kind="ref_id")

        if _is_forbidden_link(self._base_dir):
            raise OffloadPathError(
                f"Offload base_dir must not be a symlink or junction: '{self._base_dir}'."
            )
        base_root = self._base_dir.resolve(strict=False)

        run_dir = base_root / safe_run_id
        if _is_forbidden_link(run_dir):
            raise OffloadPathError(f"Offload run directory must not be a symlink: '{run_dir}'.")

        offloads_dir = run_dir / "offloads"
        if _is_forbidden_link(offloads_dir):
            raise OffloadPathError(f"Offload namespace directory must not be a symlink: '{offloads_dir}'.")

        target_path = offloads_dir / f"{safe_ref_id}.txt"
        if _is_forbidden_link(target_path):
            raise OffloadPathError(f"Offload target file must not be a symlink: '{target_path}'.")

        # 双重边界兜底：验证解析后的绝对路径严格包含于上级目录命名空间
        offloads_resolved = offloads_dir.resolve(strict=False)
        target_resolved = target_path.resolve(strict=False)
        if not offloads_resolved.is_relative_to(base_root) or not target_resolved.is_relative_to(
            offloads_resolved
        ):
            raise OffloadPathError(
                f"Resolved offload path escapes base directory for run_id={run_id!r}, ref_id={ref_id!r}."
            )

        return run_dir, offloads_dir, target_path

    def _ensure_safe_dir(self, directory: Path, *, parents: bool = False) -> None:
        """在确保目标路径非符号链接且非普通文件的前提下幂等创建目录。

        Args:
            directory: 目标目录路径。
            parents: 是否递归创建缺失的父目录。

        Raises:
            OffloadPathError: 目标为符号链接/junction 或已存在但非目录时抛出。
        """
        if _is_forbidden_link(directory):
            raise OffloadPathError(f"Offload directory must not be a symlink or junction: '{directory}'.")
        if directory.exists() and not directory.is_dir():
            raise OffloadPathError(f"Expected offload directory but found non-directory: '{directory}'.")
        directory.mkdir(parents=parents, exist_ok=True)
        # 创建后二次校验，防止并发竞争将目录替换为符号链接
        if _is_forbidden_link(directory) or not directory.is_dir():
            raise OffloadPathError(f"Offload directory failed post-creation safety check: '{directory}'.")

    def _build_preview(self, lines: list[str]) -> str:
        """构建带头尾上下文的有界预览文本，严格保证 `len(preview) <= preview_max_chars`。

        Args:
            lines: `raw_output.splitlines()` 拆出的原始行列表。

        Returns:
            有界预览字符串；空输入返回空串。
        """
        if not lines:
            return ""

        max_chars = self._preview_max_chars
        total_lines = len(lines)
        if total_lines <= self._preview_head_lines + self._preview_tail_lines:
            return _truncate_head_tail("\n".join(lines), max_chars)

        head_lines = lines[: self._preview_head_lines] if self._preview_head_lines > 0 else []
        tail_lines = lines[-self._preview_tail_lines :] if self._preview_tail_lines > 0 else []
        omitted = total_lines - len(head_lines) - len(tail_lines)

        head_text = "\n".join(head_lines)
        tail_text = "\n".join(tail_lines)
        if head_text and tail_text:
            sep = f"\n... ({omitted} lines omitted) ...\n"
        elif head_text:
            sep = f"\n... ({omitted} lines omitted) ..."
        elif tail_text:
            sep = f"... ({omitted} lines omitted) ...\n"
        else:
            return _truncate_head_tail(f"... ({omitted} lines omitted) ...", max_chars)

        combined = f"{head_text}{sep}{tail_text}"
        if len(combined) <= max_chars:
            return combined

        if len(sep) >= max_chars:
            return _truncate_head_tail(combined, max_chars)

        # 超长行场景下按字符配额分别裁剪头尾，既保留省略行数提示又严格满足 max_chars 上限
        budget = max_chars - len(sep)
        if head_text and tail_text:
            head_budget = (budget + 1) // 2
            tail_budget = budget - head_budget
            if len(head_text) < head_budget:
                tail_budget += head_budget - len(head_text)
                head_budget = len(head_text)
            elif len(tail_text) < tail_budget:
                head_budget += tail_budget - len(tail_text)
                tail_budget = len(tail_text)
            head_part = head_text[:head_budget]
            tail_part = tail_text[-tail_budget:] if tail_budget > 0 else ""
            return f"{head_part}{sep}{tail_part}"
        if head_text:
            return f"{head_text[:budget]}{sep}"
        return f"{sep}{tail_text[-budget:] if budget > 0 else ''}"

    def _put_sync(
        self,
        run_id: str,
        tool_call_id: str,
        ref_id: str,
        raw_output: str,
    ) -> OffloadRef:
        """在工作线程中执行原子落盘、UTF-8 字节统计、预览构造与 Token 计数。

        Args:
            run_id: 已校验通过的运行 ID。
            tool_call_id: 原始工具调用 ID。
            ref_id: 已生成的安全产物 ID。
            raw_output: 待持久化的原始工具输出文本。

        Returns:
            包含完整元数据与有界预览的 `OffloadRef`。
        """
        run_dir, offloads_dir, target_path = self._resolve_artifact_paths(run_id, ref_id)
        self._ensure_safe_dir(self._base_dir, parents=True)
        self._ensure_safe_dir(run_dir, parents=False)
        self._ensure_safe_dir(offloads_dir, parents=False)

        # 若配置 max_raw_bytes 且原始字节超限，则按 UTF-8 字节安全头尾截断后再落盘
        raw_bytes = raw_output.encode("utf-8")
        if self._max_raw_bytes is not None and len(raw_bytes) > self._max_raw_bytes:
            marker_bytes = f"\n... [offload truncated: exceeded {self._max_raw_bytes} bytes] ...\n".encode()
            if self._max_raw_bytes <= len(marker_bytes):
                raw_bytes = raw_bytes[: self._max_raw_bytes]
            else:
                budget = self._max_raw_bytes - len(marker_bytes)
                head_b = (budget + 1) // 2
                tail_b = budget - head_b
                head_str = raw_bytes[:head_b].decode("utf-8", errors="ignore")
                tail_str = raw_bytes[-tail_b:].decode("utf-8", errors="ignore") if tail_b > 0 else ""
                raw_output = f"{head_str}{marker_bytes.decode('utf-8')}{tail_str}"
                raw_bytes = raw_output.encode("utf-8")
            if len(raw_bytes) > self._max_raw_bytes:
                raw_output = raw_bytes[: self._max_raw_bytes].decode("utf-8", errors="ignore")
                raw_bytes = raw_output.encode("utf-8")

        # 同目录临时文件原子写入 + os.replace 切换，防止并发读者看到半截文件
        tmp_path = offloads_dir / f".{ref_id}.tmp"
        if _is_forbidden_link(tmp_path):
            raise OffloadPathError(f"Offload temp file must not be a symlink: '{tmp_path}'.")

        try:
            with tmp_path.open("w", encoding="utf-8", newline="") as fh:
                fh.write(raw_output)
                fh.flush()
            os.replace(tmp_path, target_path)
        except Exception:
            try:
                if tmp_path.exists() or tmp_path.is_symlink():
                    tmp_path.unlink()
            except OSError:
                pass
            raise

        lines = raw_output.splitlines()
        byte_size = len(raw_bytes)
        token_count = self._token_counter.count_text(raw_output)
        preview = self._build_preview(lines)

        return OffloadRef(
            ref_id=ref_id,
            run_id=run_id,
            tool_call_id=tool_call_id,
            byte_size=byte_size,
            line_count=len(lines),
            token_count=token_count,
            preview=preview,
        )

    async def put(self, run_id: str, tool_call_id: str, raw_output: str) -> OffloadRef:
        """将超阈值工具输出按 `run_id` 隔离原子落盘，并返回 `OffloadRef` 指针。

        Args:
            run_id: 当前运行唯一标识（用于目录命名空间隔离）。
            tool_call_id: 触发落盘的工具调用 ID。
            raw_output: 待持久化的完整工具输出文本。

        Returns:
            包含 `ref_id`、字节数、行数、Token 数与头尾预览的 `OffloadRef`。

        Raises:
            OffloadPathError: `run_id` 非法或存储路径命中符号链接逃逸时抛出。
        """
        safe_run_id = validate_offload_id(run_id, kind="run_id")
        ref_id = _build_safe_ref_id(tool_call_id)
        return await asyncio.to_thread(self._put_sync, safe_run_id, tool_call_id, ref_id, raw_output)

    def _delete_run_sync(self, run_id: str) -> bool:
        safe_run_id = validate_offload_id(run_id, kind="run_id")
        if _is_forbidden_link(self._base_dir):
            raise OffloadPathError(
                f"Offload base_dir must not be a symlink or junction: '{self._base_dir}'."
            )
        base_root = self._base_dir.resolve(strict=False)
        run_dir = base_root / safe_run_id
        if _is_forbidden_link(run_dir):
            raise OffloadPathError(f"Offload run directory must not be a symlink: '{run_dir}'.")
        if not run_dir.exists():
            return False
        resolved_run = run_dir.resolve(strict=False)
        if not resolved_run.is_relative_to(base_root) or resolved_run == base_root:
            raise OffloadPathError(f"Refusing to delete path outside base_dir: '{run_dir}'.")
        shutil.rmtree(resolved_run)
        return True

    async def delete_run(self, run_id: str) -> bool:
        """安全删除指定 `run_id` 命名空间下的全部 Offload 产物。"""
        return await asyncio.to_thread(self._delete_run_sync, run_id)

    def _cleanup_expired_sync(self, max_age_sec: float, current_ts: float) -> list[str]:
        if _is_forbidden_link(self._base_dir):
            raise OffloadPathError(
                f"Offload base_dir must not be a symlink or junction: '{self._base_dir}'."
            )
        if not self._base_dir.exists():
            return []
        base_root = self._base_dir.resolve(strict=False)
        deleted: list[str] = []
        for entry in base_root.iterdir():
            if _is_forbidden_link(entry) or not entry.is_dir():
                continue
            try:
                safe_name = validate_offload_id(entry.name, kind="run_id")
            except OffloadPathError:
                continue
            try:
                mtime = entry.stat().st_mtime
            except OSError:
                continue
            if (current_ts - mtime) >= max_age_sec:
                resolved_entry = entry.resolve(strict=False)
                if resolved_entry.is_relative_to(base_root) and resolved_entry != base_root:
                    shutil.rmtree(resolved_entry)
                    deleted.append(safe_name)
        return deleted

    async def cleanup_expired(
        self,
        max_age_sec: float,
        *,
        now: float | None = None,
    ) -> list[str]:
        """清理 mtime 距今不小于 `max_age_sec` 的过期运行 Offload 目录。"""
        if max_age_sec < 0:
            raise ValueError(f"max_age_sec must be >= 0, got {max_age_sec}.")
        current_ts = time.time() if now is None else float(now)
        return await asyncio.to_thread(self._cleanup_expired_sync, max_age_sec, current_ts)

    def _read_slice_sync(
        self,
        run_id: str,
        ref_id: str,
        offset: int,
        effective_limit: int,
        keyword: str | None,
    ) -> SliceResult:
        """在工作线程中流式逐行扫描目标文件，支持 1-based 分页与大小写不敏感关键词过滤。

        无论是否携带 `keyword`，返回行均附带 `L{lineno}: ` 真实 1-based 行号标记，
        并严格维护翻页不变量：当 `truncated=True` 且 `end_line > 0` 时，下一页起始行恒为 `end_line + 1`。

        Args:
            run_id: 运行唯一标识。
            ref_id: 落盘产物标识。
            offset: 1-based 原始文件起始行号。
            effective_limit: 经 `max_slice_limit` 夹紧后的单页最大返回行数。
            keyword: 可选大小写不敏感过滤子串；`None` 或空串表示全量按行分页。

        Returns:
            包含带行号正文、真实起止行号、总行数、截断标记及可选匹配总数的 `SliceResult`。

        Raises:
            OffloadPathError: 路径非法或命中符号链接时抛出。
            OffloadNotFoundError: 目标产物不存在或非常规文件时抛出。
        """
        _, _, target_path = self._resolve_artifact_paths(run_id, ref_id)
        if not target_path.exists() or not target_path.is_file():
            raise OffloadNotFoundError(
                f"Offload artifact not found: run_id={run_id!r}, ref_id={ref_id!r}."
            )

        use_keyword = bool(keyword)
        kw_lower = keyword.lower() if keyword else ""

        total_lines = 0
        total_matched = 0
        has_more_matches = False
        collected_lines: list[str] = []
        collected_chars = 0
        first_lineno = 0
        last_lineno = 0
        char_truncated = False
        # 达到行数或字符上限后仅停止收集，仍继续流式扫完全文件以获得精确 total_lines / matched_lines
        stopped_collecting = False

        with target_path.open("r", encoding="utf-8", errors="replace") as fh:
            for lineno, raw_line in enumerate(fh, start=1):
                total_lines = lineno
                line_text = raw_line.rstrip("\r\n")

                if use_keyword:
                    if kw_lower not in line_text.lower():
                        continue
                    total_matched += 1
                    if lineno < offset:
                        continue
                    if stopped_collecting:
                        has_more_matches = True
                        continue
                    if len(collected_lines) >= effective_limit:
                        stopped_collecting = True
                        has_more_matches = True
                        continue
                else:
                    if stopped_collecting or lineno < offset:
                        continue
                    if len(collected_lines) >= effective_limit:
                        stopped_collecting = True
                        continue

                formatted = f"L{lineno}: {line_text}"
                sep_len = 1 if collected_lines else 0
                projected = collected_chars + sep_len + len(formatted)

                if projected <= self._max_slice_chars:
                    collected_lines.append(formatted)
                    collected_chars = projected
                    if first_lineno == 0:
                        first_lineno = lineno
                    last_lineno = lineno
                elif not collected_lines:
                    # 单行自身即超 max_slice_chars（如压缩单行 JSON）：强制截断首行并标记截断
                    collected_lines.append(formatted[: self._max_slice_chars])
                    collected_chars = self._max_slice_chars
                    first_lineno = lineno
                    last_lineno = lineno
                    char_truncated = True
                    stopped_collecting = True
                else:
                    char_truncated = True
                    stopped_collecting = True
                    if use_keyword:
                        has_more_matches = True

        if not collected_lines:
            return SliceResult(
                ref_id=ref_id,
                content="",
                start_line=0,
                end_line=0,
                total_lines=total_lines,
                truncated=False,
                matched_lines=total_matched if use_keyword else None,
            )

        truncated = (has_more_matches or char_truncated) if use_keyword else (
            (last_lineno < total_lines) or char_truncated
        )
        return SliceResult(
            ref_id=ref_id,
            content="\n".join(collected_lines),
            start_line=first_lineno,
            end_line=last_lineno,
            total_lines=total_lines,
            truncated=truncated,
            matched_lines=total_matched if use_keyword else None,
        )

    async def read_slice(
        self,
        run_id: str,
        ref_id: str,
        *,
        offset: int = 1,
        limit: int = 80,
        keyword: str | None = None,
    ) -> SliceResult:
        """从指定 `run_id` 命名空间按行分页或按关键词非阻塞读取落盘切片。

        Args:
            run_id: 运行唯一标识。
            ref_id: 落盘产物唯一标识。
            offset: 1-based 原始文件起始行号（须 `>= 1`）。
            limit: 请求单页最大行数（须 `>= 1`，自动夹紧至 `max_slice_limit`）。
            keyword: 可选大小写不敏感子串过滤词。

        Returns:
            包含真实行号标记内容与分页元数据的 `SliceResult`。

        Raises:
            OffloadPathError: `run_id` / `ref_id` 非法或命中符号链接时抛出。
            OffloadNotFoundError: 目标文件在当前 `run_id` 下不存在时抛出。
            ValueError: `offset < 1` 或 `limit < 1` 时抛出。
        """
        safe_run_id = validate_offload_id(run_id, kind="run_id")
        safe_ref_id = validate_offload_id(ref_id, kind="ref_id")
        if offset < 1:
            raise ValueError(f"offset must be >= 1, got {offset}.")
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}.")

        effective_limit = min(limit, self._max_slice_limit)
        return await asyncio.to_thread(
            self._read_slice_sync,
            safe_run_id,
            safe_ref_id,
            offset,
            effective_limit,
            keyword,
        )


def format_offload_summary(ref: OffloadRef, *, tool_name: str) -> str:
    """将 `OffloadRef` 格式化为注入对话上下文的紧凑指针摘要文本。

    摘要采用固定的 `ref_id: <id>` 行格式，既便于 LLM 准确发起 `read_offload_slice` 检索，
    也能被 `CompactionMiddleware` 的默认规则摘要器在多轮压缩中稳定提取保留。

    Args:
        ref: 落盘成功后返回的 `OffloadRef`。
        tool_name: 产出该大输出的工具名称。

    Returns:
        包含工具名、`ref_id`、行数/字节数/Token 数、调用指引与头尾预览的紧凑文本。
    """
    header = (
        f"[Offloaded large output from tool '{tool_name}']\n"
        f"ref_id: {ref.ref_id}\n"
        f"total_lines: {ref.line_count} | byte_size: {ref.byte_size} | token_count: {ref.token_count}\n"
        f"Use {READ_OFFLOAD_SLICE_TOOL_NAME}("
        f'ref_id="{ref.ref_id}", offset=1, limit=80, keyword=None'
        f") to inspect slices or search by keyword."
    )
    if ref.preview:
        return f"{header}\nPreview:\n{ref.preview}"
    return header


class OffloadMiddleware(BaseMiddleware):
    """在 `after_tool` 节点自动将超阈值大工具输出卸载至 `OffloadStore` 的治理中间件。

    无实例级 per-run 可变状态，可安全共享于高并发 `Runner`；强制跳过
    `READ_OFFLOAD_SLICE_TOOL_NAME` 以从结构上杜绝递归卸载。

    Attributes:
        name: 固定为 `"offload"`。
        _store: 底层满足 `OffloadStore` 协议的持久化存储。
        _token_counter: 可选显式注入的固定 `TokenCounter`。
        _token_counter_factory: 未注入固定计数器时按模型名惰性构造的工厂函数。
        _token_counters: 按模型名缓存的只读 `TokenCounter` 映射表。
        _tracer: 可选 `JsonlTracer`，用于记录 `context_offload` / `context_offload_failed`。
        _skip_tool_names: 永不触发卸载的工具名称不可变集合（必含 `read_offload_slice`）。
    """

    name: str = "offload"

    def __init__(
        self,
        store: OffloadStore,
        *,
        token_counter: TokenCounter | None = None,
        token_counter_factory: Callable[[str], TokenCounter] = create_token_counter,
        tracer: JsonlTracer | None = None,
        skip_tool_names: frozenset[str] | set[str] | None = None,
    ) -> None:
        """初始化大输出自动卸载中间件。

        Args:
            store: 满足 `OffloadStore` 协议的落盘存储实现。
            token_counter: 可选固定 `TokenCounter`；为 `None` 时按 `ctx.agent.model` 惰性创建。
            token_counter_factory: 按模型名构造 `TokenCounter` 的工厂函数（可与 `Runner` 共享校准器）。
            tracer: 可选 JSONL 观测记录器。
            skip_tool_names: 额外需要跳过自动卸载的工具名集合（`read_offload_slice` 恒自动加入）。
        """
        self._store: OffloadStore = store
        self._token_counter: TokenCounter | None = token_counter
        self._token_counter_factory: Callable[[str], TokenCounter] = token_counter_factory
        self._token_counters: dict[str, TokenCounter] = {}
        self._tracer: JsonlTracer | None = tracer
        # 强制包含 read_offload_slice，确保切片工具返回值绝不触发二次递归卸载
        self._skip_tool_names: frozenset[str] = frozenset(
            {READ_OFFLOAD_SLICE_TOOL_NAME, *(skip_tool_names or ())}
        )

    def _get_token_counter(self, model: str) -> TokenCounter:
        """获取或惰性缓存与当前模型匹配的 `TokenCounter`。"""
        if self._token_counter is not None:
            return self._token_counter
        counter = self._token_counters.get(model)
        if counter is None:
            counter = self._token_counter_factory(model)
            self._token_counters[model] = counter
        return counter

    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
        """检查工具输出 Token 体积，超过 `offload_token_threshold` 时落盘并替换为精简摘要。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 已执行的 `ToolCall`。
            raw_output: 经 `ToolOutputGuardrail` 处理后的工具输出文本。

        Returns:
            未超阈值或处于跳过名单时原样返回 `raw_output`；超阈值时返回 `format_offload_summary`
            摘要（若磁盘遭遇 `OSError` 则降级为内存有界头尾截断文本）。

        Raises:
            asyncio.CancelledError: 取消信号绝不吞掉，原样传播。
            OffloadPathError: 路径安全异常绝不静默降级，原样传播。
        """
        if call.name in self._skip_tool_names:
            return raw_output

        threshold = ctx.config.offload_token_threshold
        if not raw_output or threshold <= 0:
            return raw_output

        counter = self._get_token_counter(ctx.agent.model)
        if len(raw_output) >= 4096:
            raw_tokens = await asyncio.to_thread(counter.count_text, raw_output)
        else:
            raw_tokens = counter.count_text(raw_output)
        if raw_tokens <= threshold:
            return raw_output

        try:
            ref = await self._store.put(ctx.snapshot.run_id, call.id, raw_output)
        except (asyncio.CancelledError, OffloadPathError):
            raise
        except OSError as exc:
            # 磁盘只读/空间不足等基础设施故障降级为有界内存截断，不炸毁主运行也不撑爆上下文
            if self._tracer is not None:
                self._tracer.emit(
                    run_id=ctx.snapshot.run_id,
                    event_type="context_offload_failed",
                    turn_index=ctx.snapshot.turn_count,
                    agent=ctx.agent.name,
                    data={
                        "tool": call.name,
                        "tool_call_id": call.id,
                        "raw_tokens": raw_tokens,
                        "threshold": threshold,
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                    },
                )
            err_brief = str(exc)[:200]
            notice = f"[Offload storage error: {err_brief}; output truncated in memory]\n"
            body_budget = max(1, _FALLBACK_TRUNCATE_MAX_CHARS - len(notice))
            return f"{notice}{_truncate_head_tail(raw_output, body_budget)}"

        summary = format_offload_summary(ref, tool_name=call.name)
        summary_tokens = counter.count_text(summary)
        saved_tokens = max(0, raw_tokens - summary_tokens)

        if self._tracer is not None:
            self._tracer.emit(
                run_id=ctx.snapshot.run_id,
                event_type="context_offload",
                turn_index=ctx.snapshot.turn_count,
                agent=ctx.agent.name,
                data={
                    "tool": call.name,
                    "tool_call_id": call.id,
                    "ref_id": ref.ref_id,
                    "byte_size": ref.byte_size,
                    "line_count": ref.line_count,
                    "raw_tokens": raw_tokens,
                    "summary_tokens": summary_tokens,
                    "saved_tokens": saved_tokens,
                    "threshold": threshold,
                },
            )
        return summary


def create_offload_tools(
    store: OffloadStore,
    *,
    default_limit: int = 80,
    max_limit: int = 200,
) -> list[ToolSpec]:
    """生成面向 LLM 的受控切片检索工具集（含 `read_offload_slice`），自动绑定当前 `run_id`。

    跨 Run 越权隔离不变量：工具首参声明 `ctx: TurnContext`，由 `src/core/tool.py` 自动从
    LLM 可见 JSON Schema 中剔除，运行时始终取 `ctx.snapshot.run_id` 查询存储，
    从协议层彻底阻断模型伪造 `run_id` 越权读取其他运行的落盘产物。

    Args:
        store: 满足 `OffloadStore` 协议的落盘存储实现。
        default_limit: LLM 省略 `limit` 参数时的默认单页行数（须 `>= 1` 且 `<= max_limit`）。
        max_limit: 允许单次返回的最大行数夹紧上限（须 `>= 1`）。

    Returns:
        仅包含 `read_offload_slice` 的 `ToolSpec` 列表（`risk="read_only"`, `idempotency="idempotent"`）。

    Raises:
        ValueError: `default_limit < 1`、`max_limit < 1` 或 `default_limit > max_limit` 时抛出。
    """
    if default_limit < 1 or max_limit < 1 or default_limit > max_limit:
        raise ValueError(
            f"Invalid slice limits: default_limit={default_limit}, max_limit={max_limit}. "
            "Require 1 <= default_limit <= max_limit."
        )

    @function_tool(
        name=READ_OFFLOAD_SLICE_TOOL_NAME,
        risk="read_only",
        idempotency="idempotent",
        strict_json_schema=True,
    )
    async def read_offload_slice(
        ctx: TurnContext,
        ref_id: str,
        offset: int = 1,
        limit: int = default_limit,
        keyword: str | None = None,
    ) -> str:
        """Read a paginated line slice or case-insensitive keyword search from an offloaded tool output.

        Args:
            ref_id: Offload reference ID returned by an offloaded tool summary.
            offset: 1-based starting line number in the original offloaded file (must be >= 1).
            limit: Maximum number of lines to return in this page (must be >= 1).
            keyword: Optional case-insensitive substring filter; when set, returns matching lines with real line numbers.
        """
        if offset < 1 or limit < 1:
            raise ModelBehaviorError(
                f"Invalid slice parameters for '{READ_OFFLOAD_SLICE_TOOL_NAME}': "
                f"offset={offset}, limit={limit}. Both offset and limit must be >= 1."
            )

        effective_limit = min(limit, max_limit)
        # 强制使用运行时 ctx.snapshot.run_id 隔离命名空间，绝不信任模型提供的跨 Run 指针
        result = await store.read_slice(
            ctx.snapshot.run_id,
            ref_id,
            offset=offset,
            limit=effective_limit,
            keyword=keyword,
        )

        meta_parts = [
            f"ref_id={result.ref_id}",
            f"lines={result.start_line}-{result.end_line}/{result.total_lines}",
            f"truncated={result.truncated}",
        ]
        if keyword:
            meta_parts.append(f"keyword={keyword!r}")
        if result.matched_lines is not None:
            meta_parts.append(f"matched_lines={result.matched_lines}")

        sections = [f"[offload_slice {' '.join(meta_parts)}]"]
        if result.content:
            sections.append(result.content)
        elif keyword:
            sections.append("(no matching lines in requested range)")
        else:
            sections.append("(no lines in requested range)")

        if result.truncated and result.end_line > 0:
            next_offset = result.end_line + 1
            kw_hint = f", keyword={keyword!r}" if keyword else ""
            sections.append(
                f"[More lines available: call {READ_OFFLOAD_SLICE_TOOL_NAME}"
                f'(ref_id="{result.ref_id}", offset={next_offset}, limit={effective_limit}{kw_hint})]'
            )
        return "\n".join(sections)

    return [read_offload_slice]
