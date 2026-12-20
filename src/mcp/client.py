"""单个 MCP Server 的高层协议客户端实现（握手、分页工具发现、工具调用与幂等释放）。

架构位置与上下游关系：
  - 位于 `transport.py` 与 `adapter.py` 之间，封装标准 MCP 生命周期与方法契约：
    `initialize` -> `notifications/initialized`、`tools/list`（含 `nextCursor` 分页与缓存）、
    `tools/call`（多内容块规整与 `isError` 保留）。
  - 下游直接驱动任意 `MCPTransport`（`StdioTransport` / `StreamableHttpTransport` / 测试替身）；
    上游被 `mcp_tools_to_specs` 与 `MCPToolkit` 消费。
"""

from __future__ import annotations

import base64
import binascii
import copy
import json
from collections.abc import Sequence
from typing import Any

import httpx

from src.mcp.transport import MCPTransport, StdioTransport, StreamableHttpTransport
from src.mcp.types import (
    DEFAULT_REQUEST_TIMEOUT_SEC,
    MCP_PROTOCOL_VERSION,
    MCPCallResult,
    MCPError,
    MCPToolDefinition,
    StdioServerParams,
    StreamableHttpServerParams,
)

# tools/list 分页拉取最大允许页数，防止异常服务端返回无限游标导致死循环
_MAX_TOOL_LIST_PAGES: int = 100


def _estimate_binary_bytes(raw_data: Any) -> int:
    """估算 MCP 二进制块（base64 字符串或 bytes）的实际字节长度，避免将其注入 LLM 文本上下文。"""
    if isinstance(raw_data, (bytes, bytearray)):
        return len(raw_data)
    if isinstance(raw_data, str):
        stripped = raw_data.strip()
        if not stripped:
            return 0
        try:
            return len(base64.b64decode(stripped, validate=True))
        except (binascii.Error, ValueError):
            return len(stripped.encode("utf-8"))
    return 0


def _render_mcp_content(
    content: Sequence[dict[str, Any]],
    *,
    structured_content: dict[str, Any] | None = None,
) -> str:
    """将 MCP `tools/call` 返回的多内容块规整为紧凑可读文本（屏蔽二进制 base64 膨胀）。

    Args:
        content: 远端返回的原始内容块字典序列。
        structured_content: 可选 `structuredContent` 字典；当 `content` 无有效文本时兜底序列化。

    Returns:
        按行拼接后的模型可读文本。
    """
    parts: list[str] = []
    for block in content:
        block_type = block.get("type")
        if block_type == "text":
            text = str(block.get("text", ""))
            if text:
                parts.append(text)
        elif block_type == "resource":
            resource = block.get("resource")
            if isinstance(resource, dict):
                res_text = resource.get("text")
                if isinstance(res_text, str):
                    if res_text:
                        parts.append(res_text)
                elif "blob" in resource and resource["blob"] is not None:
                    uri = resource.get("uri", "unknown")
                    mime = resource.get("mimeType", "application/octet-stream")
                    size = _estimate_binary_bytes(resource["blob"])
                    parts.append(f"[resource uri={uri} mime={mime} bytes={size}]")
                else:
                    parts.append(json.dumps(block, ensure_ascii=False))
            else:
                parts.append(json.dumps(block, ensure_ascii=False))
        elif block_type in ("image", "audio"):
            mime = block.get("mimeType", "application/octet-stream")
            size = _estimate_binary_bytes(block.get("data"))
            parts.append(f"[{block_type} mime={mime} bytes={size}]")
        else:
            parts.append(json.dumps(block, ensure_ascii=False))

    joined = "\n".join(parts)
    if not joined and structured_content is not None:
        return json.dumps(structured_content, ensure_ascii=False)
    return joined


class MCPServerClient:
    """面向单个 MCP Server 的协议客户端，托管握手、分页工具发现、工具调用与幂等清理。

    关键设计不变量：
      1. `connect()` 严格执行 `start` → `initialize` → `notifications/initialized`；
         任一步抛出 `BaseException`（含超时与 `CancelledError`）必先执行 `aclose()` 回滚资源。
      2. `list_tools()` 沿 `nextCursor` 自动翻页并缓存结果，同时防重复游标与超页死循环。
      3. `call_tool()` 保留远端 `isError=True` 于 `MCPCallResult.is_error`，不吞掉传输/RPC 异常。
    """

    def __init__(
        self,
        transport: MCPTransport,
        *,
        name: str = "mcp",
        client_name: str = "open-agent",
        client_version: str = "0.1.0",
        protocol_version: str = MCP_PROTOCOL_VERSION,
        default_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC,
    ) -> None:
        """初始化单个 MCP Server 客户端实例。

        Args:
            transport: 底层 `MCPTransport` 实例（`StdioTransport`、`StreamableHttpTransport` 等）。
            name: 客户端逻辑标识名（用于错误定位与 `MCPToolkit` 过滤/前缀映射）。
            client_name: `initialize` 握手上报的 `clientInfo.name`。
            client_version: `initialize` 握手上报的 `clientInfo.version`。
            protocol_version: 期望协商的 MCP 协议版本号。
            default_timeout_sec: 默认单次 RPC 超时秒数，必须为正数。

        Raises:
            ValueError: `default_timeout_sec` 非正时抛出。
        """
        if default_timeout_sec <= 0:
            raise ValueError("MCPServerClient.default_timeout_sec must be positive.")
        self._transport = transport
        self._name = name
        self._client_name = client_name
        self._client_version = client_version
        self._requested_protocol_version = protocol_version
        self._protocol_version = protocol_version
        self._default_timeout_sec = default_timeout_sec

        self._connected = False
        self._closed = False
        self._init_result: dict[str, Any] | None = None
        self._server_info: dict[str, Any] = {}
        self._server_capabilities: dict[str, Any] = {}
        # 本地工具列表缓存；仅在首次拉取或 force_refresh=True 时更新，aclose() 清空
        self._tools_cache: list[MCPToolDefinition] | None = None

    @classmethod
    def from_stdio(
        cls,
        params: StdioServerParams,
        *,
        name: str = "stdio",
        client_name: str = "open-agent",
        client_version: str = "0.1.0",
        protocol_version: str = MCP_PROTOCOL_VERSION,
        default_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC,
    ) -> MCPServerClient:
        """基于本地 stdio 子进程参数构造 `MCPServerClient`。

        Args:
            params: stdio 子进程启动与管道边界配置。
            name: 客户端逻辑标识名。
            client_name: 握手上报的客户端名称。
            client_version: 握手上报的客户端版本。
            protocol_version: 期望协商的 MCP 协议版本。
            default_timeout_sec: 默认 RPC 超时秒数。

        Returns:
            绑定 `StdioTransport` 的 `MCPServerClient` 实例。
        """
        return cls(
            StdioTransport(params),
            name=name,
            client_name=client_name,
            client_version=client_version,
            protocol_version=protocol_version,
            default_timeout_sec=default_timeout_sec,
        )

    @classmethod
    def from_streamable_http(
        cls,
        params: StreamableHttpServerParams,
        *,
        name: str = "http",
        client: httpx.AsyncClient | None = None,
        client_name: str = "open-agent",
        client_version: str = "0.1.0",
        protocol_version: str = MCP_PROTOCOL_VERSION,
        default_timeout_sec: float | None = None,
    ) -> MCPServerClient:
        """基于远程 Streamable HTTP 参数构造 `MCPServerClient`。

        Args:
            params: Streamable HTTP 端点、请求头与超时配置。
            name: 客户端逻辑标识名。
            client: 可选外部注入的 `httpx.AsyncClient`（如挂载 `httpx.MockTransport`）。
            client_name: 握手上报的客户端名称。
            client_version: 握手上报的客户端版本。
            protocol_version: 期望协商的 MCP 协议版本。
            default_timeout_sec: 可选默认 RPC 超时覆盖；为 `None` 时沿用 `params.timeout_sec`。

        Returns:
            绑定 `StreamableHttpTransport` 的 `MCPServerClient` 实例。
        """
        effective_timeout = (
            default_timeout_sec if default_timeout_sec is not None else params.timeout_sec
        )
        return cls(
            StreamableHttpTransport(params, client=client),
            name=name,
            client_name=client_name,
            client_version=client_version,
            protocol_version=protocol_version,
            default_timeout_sec=effective_timeout,
        )

    @property
    def name(self) -> str:
        """客户端逻辑标识名。"""
        return self._name

    @property
    def transport(self) -> MCPTransport:
        """底层 `MCPTransport` 实例。"""
        return self._transport

    @property
    def is_connected(self) -> bool:
        """当前是否已完成握手且底层传输层处于活跃可用状态。"""
        return self._connected and not self._closed and self._transport.is_started

    @property
    def protocol_version(self) -> str:
        """当前生效（协商后）的 MCP 协议版本号。"""
        return self._protocol_version

    @property
    def default_timeout_sec(self) -> float:
        """客户端默认单次 RPC 请求超时秒数。"""
        return self._default_timeout_sec

    @property
    def server_info(self) -> dict[str, Any]:
        """握手阶段返回的 `serverInfo` 字典副本。"""
        return copy.deepcopy(self._server_info)

    @property
    def server_capabilities(self) -> dict[str, Any]:
        """握手阶段返回的 `capabilities` 字典副本。"""
        return copy.deepcopy(self._server_capabilities)

    async def __aenter__(self) -> MCPServerClient:
        """异步上下文入口：自动执行传输启动与 MCP 协议握手。"""
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        """异步上下文出口：保证幂等清理连接、子进程与后台任务。"""
        await self.aclose()

    async def connect(self) -> dict[str, Any]:
        """启动传输层，严格按顺序执行 `initialize` 握手与 `notifications/initialized` 通知。

        Returns:
            服务端返回的 `initialize` 结果字典深拷贝。

        Raises:
            MCPError: 客户端已关闭、传输启动失败或握手失败时抛出。
        """
        if self._closed:
            raise MCPError(
                f"MCP client '{self._name}' is already closed and cannot reconnect.",
                server_name=self._name,
            )
        if self._connected and self._init_result is not None:
            return copy.deepcopy(self._init_result)

        try:
            await self._transport.start()
            self._transport.set_protocol_version(self._requested_protocol_version)
            init_result = await self._transport.request(
                "initialize",
                {
                    "protocolVersion": self._requested_protocol_version,
                    "capabilities": {},
                    "clientInfo": {
                        "name": self._client_name,
                        "version": self._client_version,
                    },
                },
                timeout_sec=self._default_timeout_sec,
            )

            negotiated = init_result.get("protocolVersion")
            if isinstance(negotiated, str) and negotiated.strip():
                self._protocol_version = negotiated.strip()
                self._transport.set_protocol_version(self._protocol_version)

            raw_info = init_result.get("serverInfo")
            self._server_info = copy.deepcopy(raw_info) if isinstance(raw_info, dict) else {}
            raw_caps = init_result.get("capabilities")
            self._server_capabilities = (
                copy.deepcopy(raw_caps) if isinstance(raw_caps, dict) else {}
            )
            self._init_result = copy.deepcopy(init_result)

            # 协议强制要求：收到 initialize 响应后必须立即发送 notifications/initialized 才可调用工具
            await self._transport.notify("notifications/initialized")
            self._connected = True
            return copy.deepcopy(init_result)
        except BaseException as exc:
            if isinstance(exc, MCPError) and exc.server_name is None:
                exc.server_name = self._name
            # 握手任一步失败或被取消，必须先彻底回收已拉起的子进程/连接池再重抛
            await self.aclose()
            raise

    async def list_tools(self, force_refresh: bool = False) -> list[MCPToolDefinition]:
        """拉取全部 MCP 工具定义（自动沿 `nextCursor` 翻页并本地缓存）。

        Args:
            force_refresh: 为 `True` 时忽略本地缓存强制向服务端重新分页拉取。

        Returns:
            标准化 `MCPToolDefinition` 列表浅拷贝。

        Raises:
            MCPError: 客户端未连接、响应结构非法、检测到重复游标或超最大页数上限时抛出。
        """
        self._require_connected()
        if not force_refresh and self._tools_cache is not None:
            return list(self._tools_cache)

        collected: list[MCPToolDefinition] = []
        seen_cursors: set[str] = set()
        cursor: str | None = None

        for _ in range(_MAX_TOOL_LIST_PAGES):
            params = {"cursor": cursor} if cursor is not None else None
            try:
                result = await self._transport.request(
                    "tools/list",
                    params,
                    timeout_sec=self._default_timeout_sec,
                )
            except MCPError as exc:
                if exc.server_name is None:
                    exc.server_name = self._name
                raise

            raw_tools = result.get("tools", [])
            if not isinstance(raw_tools, list):
                raise MCPError(
                    f"Invalid MCP tools/list response: 'tools' must be a list, got {type(raw_tools).__name__}.",
                    server_name=self._name,
                )

            for item in raw_tools:
                if not isinstance(item, dict):
                    raise MCPError(
                        f"Invalid MCP tool entry in tools/list: expected object, got {type(item).__name__}.",
                        server_name=self._name,
                    )
                tool_name = item.get("name")
                if not isinstance(tool_name, str) or not tool_name.strip():
                    raise MCPError(
                        "Invalid MCP tool entry in tools/list: missing non-empty 'name'.",
                        server_name=self._name,
                    )
                description = str(item.get("description") or "")
                raw_schema = item.get("inputSchema")
                input_schema = (
                    copy.deepcopy(raw_schema)
                    if isinstance(raw_schema, dict) and raw_schema
                    else {"type": "object", "properties": {}}
                )
                raw_annotations = item.get("annotations")
                annotations = (
                    copy.deepcopy(raw_annotations) if isinstance(raw_annotations, dict) else {}
                )
                collected.append(
                    MCPToolDefinition(
                        name=tool_name,
                        description=description,
                        input_schema=input_schema,
                        annotations=annotations,
                    )
                )

            next_cursor = result.get("nextCursor")
            if next_cursor is None or next_cursor == "":
                break
            if not isinstance(next_cursor, str):
                raise MCPError(
                    f"Invalid MCP nextCursor type: expected str, got {type(next_cursor).__name__}.",
                    server_name=self._name,
                )
            if next_cursor in seen_cursors:
                raise MCPError(
                    f"Duplicate nextCursor detected in MCP tools/list: {next_cursor!r}.",
                    server_name=self._name,
                )
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        else:
            raise MCPError(
                f"MCP tools/list exceeded maximum page limit ({_MAX_TOOL_LIST_PAGES}).",
                server_name=self._name,
            )

        self._tools_cache = collected
        return list(collected)

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> MCPCallResult:
        """执行 `tools/call` 并解析多内容块、结构化载荷与 `isError` 标记。

        注意：远端返回 `"isError": true` 时本方法不抛异常，原样返回 `MCPCallResult(..., is_error=True)`；
        仅在传输故障、超时或 JSON-RPC `error` 响应时抛出 `MCPError`。

        Args:
            name: MCP Server 声明的原始工具名称。
            arguments: 工具调用参数字典；为 `None` 时传空字典 `{}`。
            timeout_sec: 可选单次调用超时覆盖秒数。

        Returns:
            包含原始内容块、聚合可读文本与 `is_error` 状态的 `MCPCallResult`。

        Raises:
            MCPError: 客户端未连接、请求超时、传输异常或远端返回 JSON-RPC 错误时抛出。
        """
        self._require_connected()
        effective_timeout = timeout_sec if timeout_sec is not None else self._default_timeout_sec
        payload_args = dict(arguments) if arguments is not None else {}

        try:
            result = await self._transport.request(
                "tools/call",
                {"name": name, "arguments": payload_args},
                timeout_sec=effective_timeout,
            )
        except MCPError as exc:
            if exc.server_name is None:
                exc.server_name = self._name
            raise

        raw_content = result.get("content", [])
        if raw_content is None:
            raw_content = []
        if not isinstance(raw_content, list):
            raise MCPError(
                f"Invalid MCP tools/call response for '{name}': 'content' must be a list.",
                server_name=self._name,
            )

        blocks: list[dict[str, Any]] = []
        for item in raw_content:
            if isinstance(item, dict):
                blocks.append(copy.deepcopy(item))
            else:
                blocks.append({"type": "text", "text": str(item)})

        raw_structured = result.get("structuredContent")
        structured_content = (
            copy.deepcopy(raw_structured) if isinstance(raw_structured, dict) else None
        )
        rendered_text = _render_mcp_content(blocks, structured_content=structured_content)
        is_error = bool(result.get("isError", False))

        return MCPCallResult(
            content=tuple(blocks),
            text=rendered_text,
            is_error=is_error,
            structured_content=structured_content,
        )

    async def aclose(self) -> None:
        """幂等清理本地缓存、连接状态与底层传输资源。"""
        self._closed = True
        self._connected = False
        self._tools_cache = None
        await self._transport.aclose()

    def _require_connected(self) -> None:
        """确保客户端已完成连接且底层传输仍处于活跃状态，否则抛出 `MCPError`。"""
        if not self.is_connected:
            raise MCPError(
                f"MCP client '{self._name}' is not connected.",
                server_name=self._name,
            )
