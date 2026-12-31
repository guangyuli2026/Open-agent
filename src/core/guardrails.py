"""四层 Guardrails 函数包装器、装饰器与基于工具风险分级的硬安全风控护栏。

架构位置与上下游关系：
  - 实现 `src/core/protocols.py` 冻结的四层护栏契约：`InputGuardrail`、`ToolGuardrail`、
    `ToolOutputGuardrail` 与 `OutputGuardrail`，供 `Agent` 声明并由 `Runner` 在对应阶段调度。
  - 内置 `RiskTieredToolGuardrail`，统一封装不可绕过的高危 Shell 正则黑名单、只读挂载目录
    写保护（含路径穿越规整）以及基于 `ToolSpec.risk` 的分级审批与统一 `paused` 挂起决策。

核心安全不变量：
  1. 硬安全红线不可绕过：高危 Shell 命令黑名单与只读挂载路径写保护永远先于 `approval_handler`
     评估，即使调用方配置了恒定放行的审批回调也无法绕过。
  2. 只读目录零误伤：对 `exec_sandbox`/`destructive` 仅拦截写入、删除、改权、移动或目标落入
     只读目录的命令，确保 `cat`/`ls`/`head` 等只读读取以及从只读目录复制到工作区正常放行。
  3. 同步/异步统一适配与耗时计量：所有函数包装器自动兼容同步与异步检查回调，并在回调未填写
     `latency_ms`（等于 `0.0`）时自动回填实测毫秒数。
"""

from __future__ import annotations

import inspect
import posixpath
import re
import shlex
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Any, Literal, overload

from src.core.exceptions import UserError
from src.core.types import GuardrailDecision, GuardrailMode, RunSnapshot, ToolCall, ToolRisk, ToolSpec

# 四层护栏用户回调签名（统一兼容同步与异步返回）
InputGuardrailFn = Callable[[str, RunSnapshot], GuardrailDecision | Awaitable[GuardrailDecision]]
OutputGuardrailFn = Callable[[str, RunSnapshot], GuardrailDecision | Awaitable[GuardrailDecision]]
ToolGuardrailFn = Callable[
    [ToolCall, ToolSpec, RunSnapshot],
    GuardrailDecision | Awaitable[GuardrailDecision],
]
ToolOutputGuardrailFn = Callable[
    [ToolCall, ToolSpec, str, RunSnapshot],
    GuardrailDecision | Awaitable[GuardrailDecision],
]

# 分级工具审批回调返回值与函数签名
ApprovalDecision = Literal["approve", "reject", "pause"]
ApprovalHandler = Callable[
    [ToolCall, ToolSpec, RunSnapshot],
    ApprovalDecision | bool | Awaitable[ApprovalDecision | bool],
]

# 内置不可绕过的高危 Shell 命令正则黑名单：(规则名称, 预编译正则表达式)
DEFAULT_DANGEROUS_SHELL_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    # 1. 递归/强制删除根目录或根通配、--no-preserve-root（避免误伤 /sandbox/work/tmp 等子路径）
    (
        "rm_root",
        re.compile(
            r"(?:^|[;&|]\s*)rm\s+(?:-[a-zA-Z]*\s+|--[a-z-]+\s+)*"
            r"(?:--no-preserve-root\b|/(?:\*|\s|$|[;&|]))"
        ),
    ),
    # 2. Fork bomb（经典 bash/sh 进程炸弹）
    ("fork_bomb", re.compile(r":\s*\(\s*\)\s*\{\s*:\s*\|\s*:\s*&\s*\}\s*;\s*:")),
    # 3. 磁盘格式化命令
    ("mkfs", re.compile(r"\bmkfs(?:\.[a-z0-9_+-]+)?\b", re.IGNORECASE)),
    # 4. 原始块设备/裸盘读写 dd if=
    ("dd_raw", re.compile(r"\bdd\s+if=", re.IGNORECASE)),
    # 5. 远程脚本管道直执行（curl/wget ... | sh/bash/zsh/dash/ksh）
    (
        "pipe_to_shell",
        re.compile(r"\b(?:curl|wget)\b[^|]*\|\s*(?:ba|z|da|k)?sh\b", re.IGNORECASE),
    ),
    # 6. 根目录危险权限放开
    (
        "chmod_777_root",
        re.compile(r"\bchmod\s+(?:-[a-zA-Z]*R[a-zA-Z]*\s+)?777\s+/(?:\s|$|[;&|])"),
    ),
    # 7. 关机/重启系统指令
    ("system_power", re.compile(r"\b(?:shutdown|reboot|halt|poweroff|init\s+[06])\b")),
)

# read_only / write_local 工具中仅针对命令类参数键名执行高危 Shell 正则检查
_COMMAND_ARG_KEYS: frozenset[str] = frozenset({"cmd", "command", "shell", "script"})
# write_local / destructive 写路径保护优先检查的路径类参数键名与需跳过的正文键名
_PATH_ARG_KEYS: frozenset[str] = frozenset(
    {
        "path",
        "rel_path",
        "file_path",
        "filepath",
        "target",
        "dest",
        "destination",
        "dir",
        "directory",
        "output_path",
        "filename",
        "file",
    }
)
_CONTENT_ARG_KEYS: frozenset[str] = frozenset(
    {"content", "body", "text", "data", "message", "payload"}
)
# 折叠连续斜杠的正则（修正 posixpath.normpath 保留开头双斜杠 '//' 的 POSIX 特例）
_MULTI_SLASH_RE: re.Pattern[str] = re.compile(r"/+")
# Shell 语句分隔符集合，用于将复合命令拆分为独立子命令进行分析
_SHELL_SEPARATORS: frozenset[str] = frozenset({";", "|", "&&", "||", "&", "\n"})
# 环境变量赋值 token 模式（如 FOO=bar rm ...），解析命令名时跳过
_ENV_ASSIGN_RE: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=.*$")
# 常见命令包装前缀（解析实际执行命令时剥离）
_COMMAND_WRAPPERS: frozenset[str] = frozenset(
    {"sudo", "env", "command", "nohup", "time", "nice", "timeout", "stdbuf", "ionice"}
)
# 各命令包装前缀携带独立参数值的选项表，防止将选项值（如 sudo -u root 中的 root）误判为命令名
_WRAPPER_VALUE_OPTIONS: dict[str, frozenset[str]] = {
    "sudo": frozenset(
        {
            "-u",
            "--user",
            "-g",
            "--group",
            "-C",
            "--close-from",
            "-D",
            "--chdir",
            "-h",
            "--host",
            "-p",
            "--prompt",
            "-r",
            "--role",
            "-R",
            "--chroot",
            "-t",
            "--type",
            "-T",
            "--command-timeout",
            "-U",
            "--other-user",
        }
    ),
    "env": frozenset(
        {
            "-u",
            "--unset",
            "-C",
            "--chdir",
            "-S",
            "--split-string",
            "--block-signal",
            "--default-signal",
            "--ignore-signal",
        }
    ),
    "nice": frozenset({"-n", "--adjustment"}),
    "timeout": frozenset({"-k", "--kill-after", "-s", "--signal"}),
    "stdbuf": frozenset({"-i", "--input", "-o", "--output", "-e", "--error"}),
    "ionice": frozenset({"-c", "--class", "-n", "--classdata", "-p", "--pid", "-P", "--pgid", "-u", "--uid"}),
    "time": frozenset({"-f", "--format", "-o", "--output"}),
}
# timeout 包装命令首个位置时长参数模式（如 10 / 5.5s / 2m）
_TIMEOUT_DURATION_RE: re.Pattern[str] = re.compile(r"^[0-9]+(?:\.[0-9]+)?[smhd]?$", re.IGNORECASE)
# 任意非选项位置参数即构成写/删/改操作的 Shell 命令
_DIRECT_WRITE_COMMANDS: frozenset[str] = frozenset(
    {
        "tee",
        "rm",
        "unlink",
        "shred",
        "mv",
        "touch",
        "mkdir",
        "rmdir",
        "chmod",
        "chown",
        "chgrp",
        "truncate",
    }
)
# 仅目标路径（-t/--target-directory 或最后一个位置参数）构成写入的 Shell 命令
_TARGET_ONLY_WRITE_COMMANDS: frozenset[str] = frozenset({"cp", "install", "ln"})
# 携带独立值的常见选项（用于在提取位置参数时跳过紧随选项的值）
_COMMANDS_VALUE_OPTIONS: dict[str, frozenset[str]] = {
    "truncate": frozenset({"-s", "--size", "-r", "--reference"}),
    "mkdir": frozenset({"-m", "--mode"}),
    "touch": frozenset({"-d", "--date", "-r", "--reference", "-t"}),
    "chmod": frozenset({"--reference"}),
    "chown": frozenset({"--reference", "--from"}),
    "chgrp": frozenset({"--reference"}),
    "cp": frozenset({"-S", "--suffix", "--backup", "--preserve", "--no-preserve", "--reflink"}),
    "mv": frozenset({"-S", "--suffix", "--backup"}),
    "install": frozenset({"-g", "--group", "-m", "--mode", "-o", "--owner", "-S", "--suffix"}),
    "ln": frozenset({"-S", "--suffix", "--backup"}),
    "sed": frozenset({"-e", "--expression", "-f", "--file"}),
}
# 兜底正则：在引号未闭合导致 shlex 解析失败时，仍可捕获输出重定向目标与 dd of= 目标
_FALLBACK_REDIRECT_RE: re.Pattern[str] = re.compile(
    r"""(?:^|[^<])(?:[0-9&]*)?>>?\|?\s*(?:"([^"]+)"|'([^']+)'|([^\s;&|]+))"""
)
_DD_OF_RE: re.Pattern[str] = re.compile(
    r"""\bof=(?:"([^"]+)"|'([^']+)'|([^\s;&|]+))""", re.IGNORECASE
)


def _finalize_decision(decision: GuardrailDecision, started_at: float) -> GuardrailDecision:
    """若护栏回调未显式填充 `latency_ms`（为 `0.0`），则自动回填实测毫秒数。

    Args:
        decision: 护栏函数返回的原始 `GuardrailDecision`。
        started_at: `time.perf_counter()` 记录的检查起始时刻。

    Returns:
        已填充耗时信息的 `GuardrailDecision`。
    """
    if decision.latency_ms == 0.0:
        elapsed_ms = (time.perf_counter() - started_at) * 1000.0
        return replace(decision, latency_ms=elapsed_ms)
    return decision


@dataclass
class FunctionInputGuardrail:
    """将同步或异步校验函数包装为满足 `InputGuardrail` 协议的实例。

    注：冻结的 `InputGuardrail` Protocol 将 `name` / `mode` 声明为可变属性，
    因此此处采用非 frozen `dataclass` 以在 `mypy --strict` 下严格满足 Protocol 契约。

    Attributes:
        func: 接收 `(text, snapshot)` 并返回 `GuardrailDecision` 的同步或异步函数。
        name: 护栏唯一标识名，用于 Trace、流事件与终态原因记录。
        mode: 执行模式，`parallel`（乐观并行）或 `blocking`（前置阻塞）。
    """

    func: InputGuardrailFn
    name: str
    mode: GuardrailMode = "parallel"

    def __post_init__(self) -> None:
        """校验 `mode` 参数合法性，非法模式立即 Fail-Fast 抛出 `UserError`。"""
        if self.mode not in ("parallel", "blocking"):
            raise UserError(
                f"Invalid input guardrail mode {self.mode!r}; expected 'parallel' or 'blocking'."
            )

    async def check(self, text: str, snapshot: RunSnapshot) -> GuardrailDecision:
        """执行输入护栏校验并自动回填耗时。

        Args:
            text: 本轮用户输入或 Handoff 传递的待校验文本。
            snapshot: 当前运行快照只读视图。

        Returns:
            含 `tripwire`、`reason` 与 `latency_ms` 的护栏裁决结果。
        """
        t0 = time.perf_counter()
        result = self.func(text, snapshot)
        decision = await result if inspect.isawaitable(result) else result
        return _finalize_decision(decision, t0)


@dataclass
class FunctionOutputGuardrail:
    """将同步或异步校验函数包装为满足 `OutputGuardrail` 协议的实例。

    Attributes:
        func: 接收 `(output, snapshot)` 并返回 `GuardrailDecision` 的同步或异步函数。
        name: 护栏唯一标识名。
    """

    func: OutputGuardrailFn
    name: str

    async def check(self, output: str, snapshot: RunSnapshot) -> GuardrailDecision:
        """执行最终输出护栏校验并自动回填耗时。

        Args:
            output: 模型生成的最终回复文本。
            snapshot: 当前运行快照。

        Returns:
            护栏裁决结果。
        """
        t0 = time.perf_counter()
        result = self.func(output, snapshot)
        decision = await result if inspect.isawaitable(result) else result
        return _finalize_decision(decision, t0)


@dataclass
class FunctionToolGuardrail:
    """将同步或异步校验函数包装为满足 `ToolGuardrail` 协议的实例。

    Attributes:
        func: 接收 `(call, spec, snapshot)` 并返回 `GuardrailDecision` 的同步或异步函数。
        name: 护栏唯一标识名。
    """

    func: ToolGuardrailFn
    name: str

    async def check(
        self,
        call: ToolCall,
        spec: ToolSpec,
        snapshot: RunSnapshot,
    ) -> GuardrailDecision:
        """执行工具调用前置护栏校验并自动回填耗时。

        Args:
            call: 本次模型发起的结构化 `ToolCall`。
            spec: 对应工具的 `ToolSpec` 元数据。
            snapshot: 当前运行快照。

        Returns:
            护栏裁决结果。
        """
        t0 = time.perf_counter()
        result = self.func(call, spec, snapshot)
        decision = await result if inspect.isawaitable(result) else result
        return _finalize_decision(decision, t0)


@dataclass
class FunctionToolOutputGuardrail:
    """将同步或异步校验函数包装为满足 `ToolOutputGuardrail` 协议的实例。

    Attributes:
        func: 接收 `(call, spec, output, snapshot)` 并返回 `GuardrailDecision` 的同步或异步函数。
        name: 护栏唯一标识名。
    """

    func: ToolOutputGuardrailFn
    name: str

    async def check(
        self,
        call: ToolCall,
        spec: ToolSpec,
        output: str,
        snapshot: RunSnapshot,
    ) -> GuardrailDecision:
        """执行工具输出后置护栏校验并自动回填耗时。

        Args:
            call: 已执行的 `ToolCall`。
            spec: 对应工具的 `ToolSpec` 元数据。
            output: 工具执行返回的文本结果（或上游脱敏护栏产出的中间文本）。
            snapshot: 当前运行快照。

        Returns:
            护栏裁决结果；当 `tripwire=True` 且 `metadata["redacted_output"]` 为字符串时
            由 `Runner` 执行脱敏替换，否则执行阻断替换。
        """
        t0 = time.perf_counter()
        result = self.func(call, spec, output, snapshot)
        decision = await result if inspect.isawaitable(result) else result
        return _finalize_decision(decision, t0)


@overload
def input_guardrail(func: InputGuardrailFn) -> FunctionInputGuardrail: ...


@overload
def input_guardrail(
    *,
    name: str | None = None,
    mode: GuardrailMode = "parallel",
) -> Callable[[InputGuardrailFn], FunctionInputGuardrail]: ...


def input_guardrail(
    func: InputGuardrailFn | None = None,
    *,
    name: str | None = None,
    mode: GuardrailMode = "parallel",
) -> FunctionInputGuardrail | Callable[[InputGuardrailFn], FunctionInputGuardrail]:
    """将同步/异步校验函数装饰为 `FunctionInputGuardrail`。

    同时支持无参 `@input_guardrail` 与带参 `@input_guardrail(name=..., mode="blocking")` 写法。

    Args:
        func: 直接装饰时传入的目标校验函数。
        name: 可选自定义护栏名称，默认取 `func.__name__`。
        mode: 执行模式，仅允许 `"parallel"` 或 `"blocking"`。

    Returns:
        `FunctionInputGuardrail` 实例或接收校验函数的装饰器工厂。

    Raises:
        UserError: `mode` 不属于 `"parallel"` / `"blocking"` 时立即抛出。
    """
    if mode not in ("parallel", "blocking"):
        raise UserError(f"Invalid input guardrail mode {mode!r}; expected 'parallel' or 'blocking'.")

    def _decorate(fn: InputGuardrailFn) -> FunctionInputGuardrail:
        resolved_name: str = name or str(getattr(fn, "__name__", None) or "unnamed_guardrail")
        return FunctionInputGuardrail(func=fn, name=resolved_name, mode=mode)

    if func is not None:
        return _decorate(func)
    return _decorate


@overload
def output_guardrail(func: OutputGuardrailFn) -> FunctionOutputGuardrail: ...


@overload
def output_guardrail(
    *,
    name: str | None = None,
) -> Callable[[OutputGuardrailFn], FunctionOutputGuardrail]: ...


def output_guardrail(
    func: OutputGuardrailFn | None = None,
    *,
    name: str | None = None,
) -> FunctionOutputGuardrail | Callable[[OutputGuardrailFn], FunctionOutputGuardrail]:
    """将同步/异步校验函数装饰为 `FunctionOutputGuardrail`。

    Args:
        func: 直接装饰时传入的目标校验函数。
        name: 可选自定义护栏名称，默认取 `func.__name__`。

    Returns:
        `FunctionOutputGuardrail` 实例或装饰器工厂。
    """

    def _decorate(fn: OutputGuardrailFn) -> FunctionOutputGuardrail:
        resolved_name: str = name or str(getattr(fn, "__name__", None) or "unnamed_guardrail")
        return FunctionOutputGuardrail(func=fn, name=resolved_name)

    if func is not None:
        return _decorate(func)
    return _decorate


@overload
def tool_input_guardrail(func: ToolGuardrailFn) -> FunctionToolGuardrail: ...


@overload
def tool_input_guardrail(
    *,
    name: str | None = None,
) -> Callable[[ToolGuardrailFn], FunctionToolGuardrail]: ...


def tool_input_guardrail(
    func: ToolGuardrailFn | None = None,
    *,
    name: str | None = None,
) -> FunctionToolGuardrail | Callable[[ToolGuardrailFn], FunctionToolGuardrail]:
    """将同步/异步校验函数装饰为 `FunctionToolGuardrail`。

    Args:
        func: 直接装饰时传入的目标校验函数。
        name: 可选自定义护栏名称，默认取 `func.__name__`。

    Returns:
        `FunctionToolGuardrail` 实例或装饰器工厂。
    """

    def _decorate(fn: ToolGuardrailFn) -> FunctionToolGuardrail:
        resolved_name: str = name or str(getattr(fn, "__name__", None) or "unnamed_guardrail")
        return FunctionToolGuardrail(func=fn, name=resolved_name)

    if func is not None:
        return _decorate(func)
    return _decorate


@overload
def tool_output_guardrail(func: ToolOutputGuardrailFn) -> FunctionToolOutputGuardrail: ...


@overload
def tool_output_guardrail(
    *,
    name: str | None = None,
) -> Callable[[ToolOutputGuardrailFn], FunctionToolOutputGuardrail]: ...


def tool_output_guardrail(
    func: ToolOutputGuardrailFn | None = None,
    *,
    name: str | None = None,
) -> FunctionToolOutputGuardrail | Callable[[ToolOutputGuardrailFn], FunctionToolOutputGuardrail]:
    """将同步/异步校验函数装饰为 `FunctionToolOutputGuardrail`。

    Args:
        func: 直接装饰时传入的目标校验函数。
        name: 可选自定义护栏名称，默认取 `func.__name__`。

    Returns:
        `FunctionToolOutputGuardrail` 实例或装饰器工厂。
    """

    def _decorate(fn: ToolOutputGuardrailFn) -> FunctionToolOutputGuardrail:
        resolved_name: str = name or str(getattr(fn, "__name__", None) or "unnamed_guardrail")
        return FunctionToolOutputGuardrail(func=fn, name=resolved_name)

    if func is not None:
        return _decorate(func)
    return _decorate


def _normalize_posix_path(raw: str) -> str:
    """将原始路径规整为标准 POSIX 路径，消除 Windows 反斜杠、冗余斜杠与 `..` 路径穿越。

    Args:
        raw: 原始路径文本（可能包含引号、反斜杠、`//` 或 `..`）。

    Returns:
        经折叠斜杠与 `posixpath.normpath` 规整后的路径字符串；输入为空时返回空串。
    """
    cleaned = raw.strip().strip("\"'").replace("\\", "/")
    if not cleaned:
        return ""
    # posixpath.normpath 会按 POSIX UNC 约定保留开头双斜杠 '//'，需先手动折叠为单斜杠
    cleaned = _MULTI_SLASH_RE.sub("/", cleaned)
    return posixpath.normpath(cleaned)


def _is_within_readonly(path_candidate: str, readonly_root: str) -> bool:
    """判断候选路径经 POSIX 规整后是否落入指定只读目录或其子路径下。

    Args:
        path_candidate: 待检路径字符串。
        readonly_root: 已预先规整的只读根目录路径。

    Returns:
        命中只读目录本身或其任意子路径时返回 `True`，否则返回 `False`。
    """
    normalized = _normalize_posix_path(path_candidate)
    if not normalized:
        return False
    if readonly_root == "/":
        return normalized.startswith("/")
    return normalized == readonly_root or normalized.startswith(f"{readonly_root}/")


def _iter_strings(obj: Any) -> Iterator[str]:
    """递归提取嵌套字典、列表与集合中的全部字符串值。

    Args:
        obj: 任意 JSON 兼容参数对象。

    Yields:
        递归遍历到的每个字符串元素。
    """
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, Mapping):
        for value in obj.values():
            yield from _iter_strings(value)
    elif isinstance(obj, (list, tuple, set, frozenset)):
        for item in obj:
            yield from _iter_strings(item)


def _iter_command_strings(obj: Any) -> Iterator[str]:
    """递归提取命令类键名（`cmd`/`command`/`shell`/`script`）对应的全部字符串值。

    Args:
        obj: 工具调用的结构化参数字典或嵌套结构。

    Yields:
        命令类字段下的全部字符串值。
    """
    if isinstance(obj, Mapping):
        for key, value in obj.items():
            if isinstance(key, str) and key.lower() in _COMMAND_ARG_KEYS:
                yield from _iter_strings(value)
            else:
                yield from _iter_command_strings(value)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            yield from _iter_command_strings(item)


def _iter_path_strings(obj: Any) -> Iterator[str]:
    """精准提取路径类参数键对应的字符串值，避免将写文件正文误判为目标路径。"""
    if isinstance(obj, Mapping):
        has_path_key = any(
            isinstance(key, str) and key.lower() in _PATH_ARG_KEYS for key in obj
        )
        for key, value in obj.items():
            key_lower = key.lower() if isinstance(key, str) else ""
            if has_path_key:
                if key_lower in _PATH_ARG_KEYS:
                    yield from _iter_strings(value)
                elif isinstance(value, (Mapping, list, tuple)):
                    yield from _iter_path_strings(value)
            else:
                if key_lower in _CONTENT_ARG_KEYS:
                    continue
                if isinstance(value, str):
                    yield value
                elif isinstance(value, (Mapping, list, tuple)):
                    yield from _iter_path_strings(value)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            yield from _iter_path_strings(item)


def _match_readonly_root(candidate: str, readonly_paths: tuple[str, ...]) -> str | None:
    """检查单个路径候选是否落入任意受保护只读根目录，命中则返回该根目录。

    Args:
        candidate: 待检路径字符串。
        readonly_paths: 已规整的只读目录元组。

    Returns:
        命中的只读目录路径；未命中返回 `None`。
    """
    for ro in readonly_paths:
        if _is_within_readonly(candidate, ro):
            return ro
    return None


def _tokenize_shell(command: str) -> list[str] | None:
    """使用 POSIX `shlex`（保留 `; & | > <` 控制符）对 Shell 命令分词。

    Args:
        command: 待分析的 Shell 命令字符串。

    Returns:
        成功时返回 token 列表；遇到未闭合引号等语法异常时返回 `None` 以启用正则兜底。
    """
    lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|><")
    lexer.whitespace_split = True
    try:
        return list(lexer)
    except ValueError:
        return None


def _is_output_redirect_token(token: str) -> bool:
    """判断 token 是否为 Shell 输出重定向控制符（`>`、`>>`、`>|`、`&>`、`&>>`、`1>`、`2>` 等）。

    Args:
        token: `shlex` 产出的单个 token。

    Returns:
        属于输出重定向符返回 `True`，否则返回 `False`。
    """
    return token in (">", ">>", ">|", "&>", "&>>") or (
        token.endswith((">", ">>", ">|")) and token.rstrip(">|").isdigit()
    )


def _extract_command_write_targets(tokens: list[str]) -> list[str]:
    """从单条无控制分隔符的 Shell 子命令 token 列表中提取所有写入/删除/修改目标路径。

    仅对存在写副作用的命令提取目标路径，确保 `cat`/`ls`/`head` 及不带 `-i` 的 `sed` 等
    只读命令返回空列表（零误拦）。

    Args:
        tokens: 已经剥离输出重定向及控制分隔符后的单条子命令 token 列表。

    Returns:
        可能被该子命令写入、删除或修改的候选路径列表。
    """
    if not tokens:
        return []

    # 跳过前置环境变量赋值与 sudo/env 等包装前缀，定位真实执行的命令名
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx]
        if _ENV_ASSIGN_RE.match(tok):
            idx += 1
            continue
        base = posixpath.basename(tok).lower()
        if base in _COMMAND_WRAPPERS:
            wrapper_value_opts = _WRAPPER_VALUE_OPTIONS.get(base, frozenset())
            idx += 1
            # 跳过包装命令自身携带的短/长选项及其独立参数值（如 sudo -u root / env -u PATH / nice -n 10）
            while idx < len(tokens) and tokens[idx].startswith("-"):
                opt = tokens[idx]
                if opt == "--":
                    idx += 1
                    break
                if "=" in opt:
                    # --user=root 等内联值形式仅占当前单个 token
                    idx += 1
                    continue
                if opt in wrapper_value_opts:
                    idx += 2
                    continue
                if not opt.startswith("--") and len(opt) > 2:
                    # 识别组合短选项（如 sudo -Eu root 中末尾带值选项 -u，或 -uroot 内联紧贴值）
                    consumes_next = False
                    for pos, ch in enumerate(opt[1:]):
                        if f"-{ch}" in wrapper_value_opts:
                            consumes_next = pos == len(opt) - 2
                            break
                    idx += 2 if consumes_next else 1
                    continue
                idx += 1
            # timeout 包装命令在选项之后紧跟一个时长位置参数，需一并跳过
            if base == "timeout" and idx < len(tokens) and _TIMEOUT_DURATION_RE.match(tokens[idx]):
                idx += 1
            continue
        break

    if idx >= len(tokens):
        return []

    cmd = posixpath.basename(tokens[idx]).lower()
    args = tokens[idx + 1 :]

    if cmd == "dd":
        targets: list[str] = []
        for arg in args:
            if arg.lower().startswith("of=") and len(arg) > 3:
                targets.append(arg[3:])
        return targets

    if cmd == "sed":
        # 仅当启用原地修改（-i / --in-place / -Ei 等含 i 的短选项组合）时才视为写入
        in_place = False
        has_script_option = False
        positional: list[str] = []
        arg_idx = 0
        while arg_idx < len(args):
            arg = args[arg_idx]
            if arg == "--":
                positional.extend(args[arg_idx + 1 :])
                break
            if arg == "--in-place" or arg.startswith("--in-place="):
                in_place = True
            elif arg in ("-e", "--expression", "-f", "--file"):
                has_script_option = True
                arg_idx += 1  # 跳过紧随其后的脚本表达式或脚本文件路径
            elif arg.startswith("--expression=") or arg.startswith("--file="):
                has_script_option = True
            elif arg.startswith("-") and not arg.startswith("--") and len(arg) > 1:
                if "i" in arg[1:]:
                    in_place = True
                if "e" in arg[1:] or "f" in arg[1:]:
                    has_script_option = True
            else:
                positional.append(arg)
            arg_idx += 1
        if not in_place:
            return []
        # 未提供 -e/-f 时，sed 首个位置参数为替换脚本而非目标文件
        return positional if has_script_option else positional[1:]

    if cmd in _DIRECT_WRITE_COMMANDS or cmd in _TARGET_ONLY_WRITE_COMMANDS:
        value_opts = _COMMANDS_VALUE_OPTIONS.get(cmd, frozenset())
        explicit_targets: list[str] = []
        positional = []
        arg_idx = 0
        while arg_idx < len(args):
            arg = args[arg_idx]
            if arg == "--":
                positional.extend(args[arg_idx + 1 :])
                break
            if arg in ("-t", "--target-directory"):
                if arg_idx + 1 < len(args):
                    explicit_targets.append(args[arg_idx + 1])
                    arg_idx += 1
            elif arg.startswith("--target-directory="):
                explicit_targets.append(arg.split("=", 1)[1])
            elif arg in value_opts:
                arg_idx += 1  # 跳过选项关联值，避免误判为目标路径
            elif arg.startswith("-"):
                pass
            else:
                positional.append(arg)
            arg_idx += 1

        if cmd in _DIRECT_WRITE_COMMANDS:
            return explicit_targets + positional
        # cp / install / ln 仅检查目标目录（-t/--target-directory 或最后一个位置参数），放行只读源复制
        if explicit_targets:
            return explicit_targets
        return [positional[-1]] if len(positional) >= 2 else []

    return []


def _find_shell_readonly_write(command: str, readonly_paths: tuple[str, ...]) -> str | None:
    """检测 Shell 命令是否包含针对任一只读目录的写入、删除、改权或重定向动作。

    Args:
        command: 待检 Shell 命令文本。
        readonly_paths: 已规整的只读目录元组。

    Returns:
        命中受保护只读路径时返回该只读目录路径；若为安全命令或只读读取则返回 `None`。
    """
    if not readonly_paths or not command.strip():
        return None

    tokens = _tokenize_shell(command)
    if tokens is None:
        # 引号未闭合等导致 shlex 失败时，回退正则检查重定向与 dd of=
        for match in _FALLBACK_REDIRECT_RE.finditer(command):
            candidate = match.group(1) or match.group(2) or match.group(3) or ""
            hit = _match_readonly_root(candidate, readonly_paths)
            if hit is not None:
                return hit
        for match in _DD_OF_RE.finditer(command):
            candidate = match.group(1) or match.group(2) or match.group(3) or ""
            hit = _match_readonly_root(candidate, readonly_paths)
            if hit is not None:
                return hit
        return None

    # 遍历 token 流：拆分子命令并同时检查输出重定向目标
    current_cmd_tokens: list[str] = []
    idx = 0
    while idx < len(tokens):
        tok = tokens[idx]
        if tok in _SHELL_SEPARATORS:
            for target in _extract_command_write_targets(current_cmd_tokens):
                hit = _match_readonly_root(target, readonly_paths)
                if hit is not None:
                    return hit
            current_cmd_tokens = []
            idx += 1
            continue

        if _is_output_redirect_token(tok):
            # 将独立文件描述符前缀（如 `2 >` 中的 `2`）从命令参数中剔除
            if current_cmd_tokens and current_cmd_tokens[-1].isdigit():
                current_cmd_tokens.pop()
            if idx + 1 < len(tokens):
                redirect_target = tokens[idx + 1]
                hit = _match_readonly_root(redirect_target, readonly_paths)
                if hit is not None:
                    return hit
                idx += 2
                continue
            idx += 1
            continue

        current_cmd_tokens.append(tok)
        idx += 1

    for target in _extract_command_write_targets(current_cmd_tokens):
        hit = _match_readonly_root(target, readonly_paths)
        if hit is not None:
            return hit

    return None


class RiskTieredToolGuardrail:
    """基于 `ToolSpec.risk` 的分级工具护栏：硬黑名单 + 只读路径写保护 + 分级审批/挂起。

    严格遵循“硬安全红线优先于审批回调”的评估顺序：
      1. 高危 Shell 正则黑名单（不可绕过硬阻断）；
      2. 只读挂载目录写保护（不可绕过硬阻断，放行只读读取）；
      3. `blocked_risks` 策略黑名单阻断；
      4. `pause_on_risk` 审批回调即时裁决或触发统一 `paused` 挂起；
      5. 默认放行。

    Attributes:
        name: 护栏唯一名称（实例属性，严格满足冻结的 `ToolGuardrail` Protocol）。
        _blocked_risks: 禁止执行的工具风险等级集合。
        _pause_on_risk: 需要审批或触发挂起的风险等级集合（默认 `{"destructive"}`）。
        _readonly_paths: 已规整为标准 POSIX 路径的只读保护目录元组。
        _shell_patterns: 合并内置黑名单与扩展规则后的预编译正则列表。
        _approval_handler: 可选同步/异步人工或策略审批回调。
    """

    def __init__(
        self,
        *,
        name: str = "risk_tiered_tool_guardrail",
        blocked_risks: frozenset[ToolRisk] | set[ToolRisk] = frozenset(),
        pause_on_risk: frozenset[ToolRisk] | set[ToolRisk] = frozenset({"destructive"}),
        readonly_paths: tuple[str, ...] = ("/sandbox/uploads",),
        extra_shell_patterns: tuple[tuple[str, re.Pattern[str]], ...] = (),
        approval_handler: ApprovalHandler | None = None,
    ) -> None:
        """初始化分级工具护栏。

        Args:
            name: 护栏唯一标识名。
            blocked_risks: 直接硬阻断的工具风险等级集合。
            pause_on_risk: 需经审批或挂起等待人工裁决的工具风险等级集合。
            readonly_paths: 禁止写入的只读挂载目录路径元组（默认 `("/sandbox/uploads",)`）。
            extra_shell_patterns: 业务方追加的高危 Shell 正则规则 `(rule_name, pattern)` 元组。
            approval_handler: 可选审批回调函数，返回 `"approve"`/`"reject"`/`"pause"` 或 `bool`。
        """
        self.name: str = name
        self._blocked_risks: frozenset[ToolRisk] = frozenset(blocked_risks)
        self._pause_on_risk: frozenset[ToolRisk] = frozenset(pause_on_risk)
        self._readonly_paths: tuple[str, ...] = tuple(
            norm for raw in readonly_paths if (norm := _normalize_posix_path(raw))
        )
        self._shell_patterns: tuple[tuple[str, re.Pattern[str]], ...] = (
            DEFAULT_DANGEROUS_SHELL_PATTERNS + tuple(extra_shell_patterns)
        )
        self._approval_handler = approval_handler

    async def check(
        self,
        call: ToolCall,
        spec: ToolSpec,
        snapshot: RunSnapshot,
    ) -> GuardrailDecision:
        """按安全优先级顺序评估工具调用并返回阻断、挂起或放行裁决。

        Args:
            call: 本次模型发起的结构化 `ToolCall`。
            spec: 目标工具的 `ToolSpec` 元数据。
            snapshot: 当前运行快照。

        Returns:
            包含 `tripwire`、`reason`、`latency_ms` 及结构化 `metadata` 的 `GuardrailDecision`。

        Raises:
            UserError: `approval_handler` 返回非 `"approve"`/`"reject"`/`"pause"`/`bool` 的非法值时抛出。
        """
        t0 = time.perf_counter()

        # 1. 高危 Shell 命令正则黑名单（硬红线，绝不可被 approval_handler 绕过）
        shell_texts = (
            list(_iter_strings(call.arguments))
            if spec.risk in ("exec_sandbox", "destructive")
            else list(_iter_command_strings(call.arguments))
        )
        for text in shell_texts:
            for rule_name, pattern in self._shell_patterns:
                if pattern.search(text):
                    return GuardrailDecision(
                        tripwire=True,
                        reason=f"Blocked dangerous shell command matching '{rule_name}'.",
                        latency_ms=(time.perf_counter() - t0) * 1000.0,
                        metadata={"action": "block", "rule": rule_name, "risk": spec.risk},
                    )

        # 2. 只读挂载路径写保护（硬红线，覆盖结构化写工具与 Shell 写动作，不误伤只读读取）
        if self._readonly_paths:
            if spec.risk in ("write_local", "destructive"):
                for text in _iter_path_strings(call.arguments):
                    ro_hit = _match_readonly_root(text, self._readonly_paths)
                    if ro_hit is not None:
                        return GuardrailDecision(
                            tripwire=True,
                            reason=f"Write access to read-only path '{ro_hit}' is prohibited.",
                            latency_ms=(time.perf_counter() - t0) * 1000.0,
                            metadata={
                                "action": "block",
                                "rule": "readonly_path_protection",
                                "path": ro_hit,
                                "risk": spec.risk,
                            },
                        )

            if spec.risk in ("exec_sandbox", "destructive"):
                for text in _iter_strings(call.arguments):
                    ro_hit = _find_shell_readonly_write(text, self._readonly_paths)
                    if ro_hit is not None:
                        return GuardrailDecision(
                            tripwire=True,
                            reason=f"Write access to read-only path '{ro_hit}' is prohibited.",
                            latency_ms=(time.perf_counter() - t0) * 1000.0,
                            metadata={
                                "action": "block",
                                "rule": "readonly_path_protection",
                                "path": ro_hit,
                                "risk": spec.risk,
                            },
                        )

        # 3. 风险等级黑名单阻断
        if spec.risk in self._blocked_risks:
            return GuardrailDecision(
                tripwire=True,
                reason=f"Tool '{spec.name}' with risk='{spec.risk}' is blocked by policy.",
                latency_ms=(time.perf_counter() - t0) * 1000.0,
                metadata={"action": "block", "risk": spec.risk},
            )

        # 4. 需审批/挂起风险等级处理（同步/异步审批回调或默认触发统一 paused 挂起）
        if spec.risk in self._pause_on_risk:
            if self._approval_handler is not None:
                raw_decision = self._approval_handler(call, spec, snapshot)
                resolved: ApprovalDecision | bool = (
                    await raw_decision if inspect.isawaitable(raw_decision) else raw_decision
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                if resolved is True or resolved == "approve":
                    return GuardrailDecision(
                        tripwire=False,
                        latency_ms=elapsed_ms,
                        metadata={"action": "approve", "risk": spec.risk},
                    )
                if resolved is False or resolved == "reject":
                    return GuardrailDecision(
                        tripwire=True,
                        reason=f"Tool '{spec.name}' rejected by approval handler.",
                        latency_ms=elapsed_ms,
                        metadata={"action": "block", "risk": spec.risk},
                    )
                if resolved == "pause":
                    return GuardrailDecision(
                        tripwire=True,
                        reason=f"Tool '{spec.name}' (risk={spec.risk}) paused for human approval.",
                        latency_ms=elapsed_ms,
                        metadata={"action": "pause", "risk": spec.risk},
                    )
                raise UserError(
                    f"Invalid approval_handler decision {resolved!r}; "
                    "expected 'approve', 'reject', 'pause', or bool."
                )

            return GuardrailDecision(
                tripwire=True,
                reason=f"Tool '{spec.name}' (risk={spec.risk}) requires human approval.",
                latency_ms=(time.perf_counter() - t0) * 1000.0,
                metadata={"action": "pause", "risk": spec.risk},
            )

        # 5. 默认放行
        return GuardrailDecision(
            tripwire=False,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
            metadata={"action": "allow", "risk": spec.risk},
        )
