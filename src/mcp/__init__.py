"""精简纯 asyncio MCP 客户端包公开导出入口。

统一导出 MCP 协议常量、连接参数、异常、`stdio`/`Streamable HTTP` 双传输层、
单 Server 协议客户端及面向无状态 `Agent` 的 `ToolSpec` 适配器与 `MCPToolkit`。
"""

from __future__ import annotations

from src.mcp.adapter import MCPToolkit, mcp_tools_to_specs
from src.mcp.client import MCPServerClient
from src.mcp.transport import MCPTransport, StdioTransport, StreamableHttpTransport
from src.mcp.types import (
    DEFAULT_CLOSE_TIMEOUT_SEC,
    DEFAULT_REQUEST_TIMEOUT_SEC,
    DEFAULT_STDERR_BUFFER_LINES,
    DEFAULT_STDIO_LIMIT_BYTES,
    MCP_PROTOCOL_VERSION,
    MCPCallResult,
    MCPError,
    MCPToolDefinition,
    MCPToolFilter,
    StdioServerParams,
    StreamableHttpServerParams,
)

__all__ = [
    "DEFAULT_CLOSE_TIMEOUT_SEC",
    "DEFAULT_REQUEST_TIMEOUT_SEC",
    "DEFAULT_STDERR_BUFFER_LINES",
    "DEFAULT_STDIO_LIMIT_BYTES",
    "MCP_PROTOCOL_VERSION",
    "MCPCallResult",
    "MCPError",
    "MCPServerClient",
    "MCPToolDefinition",
    "MCPToolFilter",
    "MCPToolkit",
    "MCPTransport",
    "StdioServerParams",
    "StdioTransport",
    "StreamableHttpServerParams",
    "StreamableHttpTransport",
    "mcp_tools_to_specs",
]
