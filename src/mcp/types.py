"""MCP 协议客户端核心常量、受控异常与数据模型定义。

架构位置与上下游关系：
  - 位于 `src/mcp/` 最底层，零外部 SDK 依赖，仅依赖标准库与 `src.core.exceptions.AgentRuntimeError`。
  - 上游服务于 `transport.py`、`client.py` 与 `adapter.py`，提供统一的参数校验模型、
    工具定义/调用结果结构与过滤规则。
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from src.core.exceptions import AgentRuntimeError

# MCP 协议默认协商版本（Streamable HTTP 规范版本）
MCP_PROTOCOL_VERSION: str = "2025-03-26"
# stdio 子进程 stdout/stderr 单行读取缓冲上限（10 MiB，突破 asyncio 默认 64 KiB LimitOverrunError）
DEFAULT_STDIO_LIMIT_BYTES: int = 10 * 1024 * 1024
# stdio 子进程 stderr 环形诊断日志默认保留行数
DEFAULT_STDERR_BUFFER_LINES: int = 100
# 单次 MCP JSON-RPC 请求默认超时（秒）
DEFAULT_REQUEST_TIMEOUT_SEC: float = 30.0
# stdio 子进程关闭阶段等待优雅退出的默认超时（秒）
DEFAULT_CLOSE_TIMEOUT_SEC: float = 5.0
# stdio 子进程默认允许从宿主机继承的安全系统环境变量白名单（按大写键名匹配，禁透传业务密钥）
DEFAULT_STDIO_ENV_ALLOWLIST: frozenset[str] = frozenset(
    {
        # 跨平台基础与 Python 运行时变量
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "TMP",
        "TMPDIR",
        "TEMP",
        "TZ",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "PYTHONUTF8",
        "PYTHONIOENCODING",
        "VIRTUAL_ENV",
        "CONDA_PREFIX",
        # Windows 必需系统变量
        "SYSTEMROOT",
        "COMSPEC",
        "PATHEXT",
        "WINDIR",
        "OS",
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "APPDATA",
        "LOCALAPPDATA",
        "PROGRAMDATA",
        "PROGRAMFILES",
        "PROGRAMFILES(X86)",
        "COMMONPROGRAMFILES",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
        "SYSTEMDRIVE",
    }
)


class MCPError(AgentRuntimeError):
    """MCP 传输故障、握手失败、请求超时或远端 JSON-RPC / 工具执行错误。

    继承 `AgentRuntimeError` 以自动归入运行时受控异常体系；当携带子进程 `stderr`
    尾部日志时，自动在错误消息末尾附带最近最多 5 行摘要以便排障。

    Attributes:
        code: 可选 JSON-RPC 错误码或 HTTP 状态码。
        data: 可选 JSON-RPC 错误附加数据载荷。
        server_name: 触发该错误的 MCP Server 逻辑名称。
        stderr_tail: 故障发生时捕获的子进程最近若干行 `stderr` 诊断日志。
    """

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        data: Any = None,
        server_name: str | None = None,
        stderr_tail: tuple[str, ...] = (),
    ) -> None:
        """初始化 MCP 异常实例并在存在 `stderr_tail` 时追加紧凑诊断摘要。

        Args:
            message: 核心错误描述。
            code: 可选 JSON-RPC 错误码或 HTTP 状态码。
            data: 可选远端错误附加数据。
            server_name: 可选 MCP Server 标识名。
            stderr_tail: 可选子进程 `stderr` 环形缓存快照。
        """
        self.code = code
        self.data = data
        self.server_name = server_name
        self.stderr_tail = tuple(stderr_tail)
        full_message = message
        if self.stderr_tail:
            tail_preview = " | ".join(self.stderr_tail[-5:])
            full_message = f"{message} [stderr_tail: {tail_preview}]"
        super().__init__(full_message)


@dataclass(frozen=True)
class StdioServerParams:
    """本地 stdio MCP Server 启动参数与管道安全边界配置。

    Attributes:
        command: 可执行文件路径或命令名（经 `create_subprocess_exec` 直接拉起，禁止经由 shell）。
        args: 传递给子进程的命令行参数序列，初始化时规整为不可变 `tuple`。
        env: 可选附加环境变量映射；叠加在安全白名单（或当 `inherit_env=True` 时叠加在全量
            `os.environ`）之上，禁止默认把宿主机 `OPENAI_API_KEY` 等密钥泄露给第三方子进程。
        inherit_env: 是否继承全量宿主机 `os.environ`（默认 `False`，仅继承 `DEFAULT_STDIO_ENV_ALLOWLIST`）。
        cwd: 可选子进程工作目录。
        encoding: stdio JSON-RPC 帧与 stderr 解码字符集，默认 `utf-8`。
        limit_bytes: `StreamReader` 单行缓冲上限字节数，默认 `10 MiB`。
        stderr_buffer_lines: 后台排空任务保留的最近 stderr 行数；设为 `0` 仍持续排空但不缓存。
        close_timeout_sec: 关闭阶段等待子进程优雅退出的超时秒数。
    """

    command: str
    args: Sequence[str] = ()
    env: Mapping[str, str] | None = None
    inherit_env: bool = False
    cwd: str | None = None
    encoding: str = "utf-8"
    limit_bytes: int = DEFAULT_STDIO_LIMIT_BYTES
    stderr_buffer_lines: int = DEFAULT_STDERR_BUFFER_LINES
    close_timeout_sec: float = DEFAULT_CLOSE_TIMEOUT_SEC

    def __post_init__(self) -> None:
        """校验启动参数合法性，并将 `args` / `env` 规整为隔离副本。

        Raises:
            ValueError: `command` 为空、缓冲/超时阈值非正或 `stderr_buffer_lines` 为负时抛出。
        """
        if not self.command or not self.command.strip():
            raise ValueError("StdioServerParams.command must be a non-empty string.")
        if self.limit_bytes <= 0:
            raise ValueError("StdioServerParams.limit_bytes must be positive.")
        if self.stderr_buffer_lines < 0:
            raise ValueError("StdioServerParams.stderr_buffer_lines must be >= 0.")
        if self.close_timeout_sec <= 0:
            raise ValueError("StdioServerParams.close_timeout_sec must be positive.")
        object.__setattr__(self, "args", tuple(self.args))
        if self.env is not None:
            object.__setattr__(self, "env", dict(self.env))


@dataclass(frozen=True)
class StreamableHttpServerParams:
    """远程 MCP Streamable HTTP 端点连接与超时配置。

    Attributes:
        url: MCP Streamable HTTP 统一端点 URL。
        headers: 可选附加 HTTP 请求头（如认证 `Authorization` 凭据），初始化时拷贝隔离。
        timeout_sec: 单次请求读/写总超时秒数。
        connect_timeout_sec: TCP/TLS 建连超时秒数。
        terminate_on_close: `aclose()` 时若持有 `Mcp-Session-Id`，是否尽最大努力发送 `HTTP DELETE`。
    """

    url: str
    headers: Mapping[str, str] = field(default_factory=dict)
    timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC
    connect_timeout_sec: float = 15.0
    terminate_on_close: bool = True

    def __post_init__(self) -> None:
        """校验端点 URL 与超时配置，并复制 `headers` 防止外部篡改。

        Raises:
            ValueError: `url` 为空或任一超时配置非正时抛出。
        """
        if not self.url or not self.url.strip():
            raise ValueError("StreamableHttpServerParams.url must be a non-empty URL.")
        if self.timeout_sec <= 0 or self.connect_timeout_sec <= 0:
            raise ValueError("StreamableHttpServerParams timeouts must be positive.")
        object.__setattr__(self, "headers", dict(self.headers))


@dataclass(frozen=True)
class MCPToolDefinition:
    """MCP `tools/list` 返回的标准化工具定义。

    Attributes:
        name: MCP Server 原始工具名称（远端 RPC 调用主键）。
        description: 暴露给模型的工具功能描述文本。
        input_schema: 工具入参 JSON Schema 字典副本。
        annotations: 服务端可选附加的工具元数据注解字典。
    """

    name: str
    description: str = ""
    input_schema: dict[str, Any] = field(
        default_factory=lambda: {"type": "object", "properties": {}}
    )
    annotations: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class MCPCallResult:
    """MCP `tools/call` 返回的原始内容块、聚合可读文本与错误标记。

    Attributes:
        content: 远端返回的原始内容块字典元组（深拷贝隔离）。
        text: 经多内容块规整拼接后的模型可读文本（二进制块替换为紧凑占位摘要）。
        is_error: 远端 MCP 响应中的 `isError` 业务错误标记。
        structured_content: 可选 `structuredContent` 结构化 JSON 字典。
    """

    content: tuple[dict[str, Any], ...]
    text: str
    is_error: bool = False
    structured_content: dict[str, Any] | None = None


@dataclass(frozen=True)
class MCPToolFilter:
    """基于白名单 / 黑名单的 MCP 工具过滤器（始终按原始 MCP 工具名匹配）。

    Attributes:
        allowlist: 可选白名单集合；为 `None` 表示不限白名单，为空集合表示拒绝全部工具。
        denylist: 黑名单集合；同时出现在黑白名单时以黑名单剔除为准。
    """

    allowlist: frozenset[str] | None = None
    denylist: frozenset[str] = frozenset()

    @classmethod
    def from_iterables(
        cls,
        *,
        allowlist: Iterable[str] | None = None,
        denylist: Iterable[str] | None = None,
    ) -> MCPToolFilter:
        """从任意字符串可迭代对象构造不可变 `MCPToolFilter`。

        Args:
            allowlist: 可选允许暴露的原始工具名集合。
            denylist: 可选禁止暴露的原始工具名集合。

        Returns:
            已完成集合冻结的 `MCPToolFilter` 实例。
        """
        return cls(
            allowlist=frozenset(allowlist) if allowlist is not None else None,
            denylist=frozenset(denylist) if denylist is not None else frozenset(),
        )

    def allows(self, tool_name: str) -> bool:
        """判断给定原始 MCP 工具名是否允许暴露。

        Args:
            tool_name: MCP Server 声明的原始工具名称。

        Returns:
            若满足白名单且不在黑名单内则返回 `True`，否则返回 `False`。
        """
        if self.allowlist is not None and tool_name not in self.allowlist:
            return False
        return tool_name not in self.denylist
