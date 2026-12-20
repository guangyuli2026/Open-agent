"""纯标准库零外网 stdio MCP Demo Server（供 Step 3 离线演示与集成测试共用）。

设计要点：
  1. 零第三方依赖，全程通过 `sys.stdin.buffer` / `sys.stdout.buffer` / `sys.stderr.buffer`
     执行 UTF-8 二进制逐行读写，规避 Windows GBK 编码与 CRLF 换行错乱。
  2. 支持 `--page-size`（启用 `tools/list` 的 `nextCursor` 分页）与 `--stderr-lines`
     （启动时输出大量 stderr 日志用于验证 Windows 匿名管道防死锁）。
  3. 遇到 `stdin` EOF 立即干净退出（返回码 `0`），配合 `StdioTransport.aclose()` 验证 0 僵尸进程。
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

# 内置确定性离线城市天气表（摄氏度）
_WEATHER_TABLE: dict[str, tuple[str, float]] = {
    "shanghai": ("Partly Cloudy", 22.0),
    "beijing": ("Clear", 18.0),
    "tokyo": ("Sunny", 20.5),
    "london": ("Light Rain", 13.0),
    "san francisco": ("Foggy", 15.5),
}

# MCP tools/list 暴露的 4 个零外网确定性工具定义
_TOOLS: list[dict[str, Any]] = [
    {
        "name": "lookup_weather",
        "description": "Look up deterministic offline weather information for a given city.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "city": {
                    "type": "string",
                    "description": "City name, such as Shanghai or Tokyo.",
                },
                "unit": {
                    "type": "string",
                    "enum": ["celsius", "fahrenheit"],
                    "default": "celsius",
                    "description": "Optional temperature unit.",
                },
            },
            "required": ["city"],
            # 刻意保留开放属性与可选参数，用于验证 MCP 适配器 strict_json_schema=False 兼容性
            "additionalProperties": True,
        },
    },
    {
        "name": "add_numbers",
        "description": "Compute the sum of two numbers.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "a": {"type": "number", "description": "First number."},
                "b": {"type": "number", "description": "Second number."},
            },
            "required": ["a", "b"],
        },
    },
    {
        "name": "generate_large_payload",
        "description": "Generate a deterministic text payload of size_kb KiB to test large stdio frames.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "size_kb": {
                    "type": "integer",
                    "default": 128,
                    "description": "Payload size in KiB (1 KiB = 1024 bytes).",
                },
            },
        },
    },
    {
        "name": "simulate_tool_error",
        "description": "Return a tool result with isError=true to verify error handling.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "message": {
                    "type": "string",
                    "default": "simulated failure",
                    "description": "Error message text to return.",
                },
            },
        },
    },
]


def _write_json_line(payload: dict[str, Any]) -> None:
    """将单条 JSON-RPC 2.0 响应以 UTF-8 紧凑单行帧写入 `stdout` 二进制流并刷新。"""
    encoded = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode(
        "utf-8"
    )
    sys.stdout.buffer.write(encoded)
    sys.stdout.buffer.flush()


def _emit_startup_stderr(line_count: int) -> None:
    """启动时向 `stderr` 输出指定行数的诊断日志（每行 >180B，便于测试 Windows 4 KiB 管道防死锁）。"""
    if line_count <= 0:
        return
    padding = "x" * 140
    for idx in range(1, line_count + 1):
        line = f"[demo-mcp-server] startup log {idx:04d}/{line_count:04d} {padding}\n"
        sys.stderr.buffer.write(line.encode("utf-8"))
    sys.stderr.buffer.flush()


def _call_builtin_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """执行内置确定性工具并返回 MCP `tools/call` 结果字典。

    Args:
        name: 工具名称。
        arguments: 工具参数字典。

    Returns:
        包含 `content` 列表与 `isError` 布尔标记的结果字典。

    Raises:
        KeyError: 请求未知工具名时抛出。
        ValueError: 参数类型非法或缺失必填参数时抛出。
    """
    if name == "lookup_weather":
        city = str(arguments.get("city", "")).strip()
        if not city:
            raise ValueError("Missing required parameter 'city'.")
        unit = str(arguments.get("unit", "celsius")).strip().lower()
        condition, temp_c = _WEATHER_TABLE.get(city.lower(), ("Clear", 21.0))
        if unit == "fahrenheit":
            temp_f = temp_c * 9.0 / 5.0 + 32.0
            summary = f"Weather in {city}: {condition}, {temp_f:.1f}°F"
        else:
            summary = f"Weather in {city}: {condition}, {temp_c:.1f}°C"
        return {"content": [{"type": "text", "text": summary}], "isError": False}

    if name == "add_numbers":
        if "a" not in arguments or "b" not in arguments:
            raise ValueError("Missing required parameters 'a' and 'b'.")
        a = float(arguments["a"])
        b = float(arguments["b"])
        total = a + b
        formatted = str(int(total)) if total.is_integer() else f"{total:g}"
        return {"content": [{"type": "text", "text": formatted}], "isError": False}

    if name == "generate_large_payload":
        size_kb = max(1, int(arguments.get("size_kb", 128)))
        target_bytes = size_kb * 1024
        header = f"LARGE_PAYLOAD:{size_kb}KiB:"
        body = header + ("A" * max(0, target_bytes - len(header)))
        return {"content": [{"type": "text", "text": body}], "isError": False}

    if name == "simulate_tool_error":
        message = str(arguments.get("message", "simulated failure"))
        return {"content": [{"type": "text", "text": message}], "isError": True}

    raise KeyError(name)


def _handle_request(
    msg: dict[str, Any],
    *,
    page_size: int,
) -> dict[str, Any] | None:
    """处理单条 JSON-RPC 2.0 消息；通知类消息返回 `None`，请求类消息返回响应字典。"""
    method = msg.get("method")
    has_id = "id" in msg
    msg_id = msg.get("id")
    params = msg.get("params")
    params_dict: dict[str, Any] = params if isinstance(params, dict) else {}

    # 通知消息无 id，按 JSON-RPC 2.0 规范不回包
    if not has_id:
        return None

    if method == "initialize":
        requested_ver = params_dict.get("protocolVersion")
        negotiated = (
            requested_ver
            if isinstance(requested_ver, str) and requested_ver.strip()
            else "2025-03-26"
        )
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "protocolVersion": negotiated,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "open-agent-demo-mcp-server", "version": "0.1.0"},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {}}

    if method == "tools/list":
        if page_size <= 0:
            return {"jsonrpc": "2.0", "id": msg_id, "result": {"tools": _TOOLS}}

        raw_cursor = params_dict.get("cursor")
        try:
            offset = int(raw_cursor) if raw_cursor is not None else 0
        except (TypeError, ValueError):
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32602, "message": f"Invalid cursor: {raw_cursor!r}"},
            }
        if offset < 0 or offset > len(_TOOLS):
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32602, "message": f"Cursor out of range: {offset}"},
            }
        page = _TOOLS[offset : offset + page_size]
        next_offset = offset + page_size
        result: dict[str, Any] = {"tools": page}
        if next_offset < len(_TOOLS):
            result["nextCursor"] = str(next_offset)
        return {"jsonrpc": "2.0", "id": msg_id, "result": result}

    if method == "tools/call":
        tool_name = params_dict.get("name")
        raw_args = params_dict.get("arguments")
        args_dict: dict[str, Any] = raw_args if isinstance(raw_args, dict) else {}
        if not isinstance(tool_name, str) or not tool_name:
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32602, "message": "Missing tool 'name'."},
            }
        try:
            call_result = _call_builtin_tool(tool_name, args_dict)
        except KeyError:
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32602, "message": f"Unknown tool: {tool_name}"},
            }
        except ValueError as exc:
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32602, "message": str(exc)},
            }
        return {"jsonrpc": "2.0", "id": msg_id, "result": call_result}

    return {
        "jsonrpc": "2.0",
        "id": msg_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def main(argv: list[str] | None = None) -> int:
    """运行 stdio MCP Demo Server 主循环，直至 `stdin` EOF 后以退出码 `0` 结束。"""
    parser = argparse.ArgumentParser(description="Pure-stdlib stdio MCP demo server.")
    parser.add_argument(
        "--page-size",
        type=int,
        default=0,
        help="Optional tools/list page size (>0 enables nextCursor pagination).",
    )
    parser.add_argument(
        "--stderr-lines",
        type=int,
        default=0,
        help="Optional number of diagnostic lines emitted to stderr on startup.",
    )
    args = parser.parse_args(argv)

    _emit_startup_stderr(args.stderr_lines)

    while True:
        raw_line = sys.stdin.buffer.readline()
        if not raw_line:
            break
        text = raw_line.decode("utf-8", errors="replace").strip()
        if not text:
            continue
        try:
            msg = json.loads(text)
        except json.JSONDecodeError as exc:
            try:
                _write_json_line(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": -32700, "message": f"Parse error: {exc}"},
                    }
                )
            except OSError:
                break
            continue

        if not isinstance(msg, dict):
            continue

        response = _handle_request(msg, page_size=args.page_size)
        if response is not None:
            try:
                _write_json_line(response)
            except OSError:
                break

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
