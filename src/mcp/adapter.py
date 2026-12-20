"""MCP 工具到 `ToolSpec` 的无侵入适配器与多 Server 工具集生命周期管理器。

架构位置与上下游关系：
  - 位于 `src/mcp/` 最上层，将 `MCPServerClient` 暴露的远端工具适配为 `src/core` 标准
    `ToolSpec`，使其天然复用 `Runner` 的四层 Guardrails、Middleware、风险分级调度、
    单工具超时与 `JsonlTracer` 管线，零修改 `src/core/`。
  - 恪守无状态 `Agent` 架构守则：`Agent` 仅接收纯 `list[ToolSpec]`，不持有任何活跃
    连接；多 Server 生命周期由 `async with MCPToolkit(...)` 统一托管与回滚释放。
"""

from __future__ import annotations

import copy
import logging
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from src.core.exceptions import ModelBehaviorError, UserError
from src.core.strict_schema import ensure_strict_json_schema
from src.core.types import ToolHandler, ToolIdempotency, ToolRisk, ToolSpec, TurnContext
from src.mcp.client import MCPServerClient
from src.mcp.types import MCPError, MCPToolFilter

_logger = logging.getLogger(__name__)


def _make_mcp_tool_handler(
    client: MCPServerClient,
    *,
    remote_name: str,
    exposed_name: str,
) -> ToolHandler:
    """为单个 MCP 工具构造独立闭包 `ToolHandler`（隔离循环变量并绑定原始远端工具名）。

    Args:
        client: 目标 `MCPServerClient` 实例。
        remote_name: MCP Server 声明的原始工具名（发往 `tools/call`）。
        exposed_name: 经前缀拼接后暴露给 LLM 与 `Runner` 的工具名（用于报错定位）。

    Returns:
        符合 `ToolHandler` 契约的异步工具执行协程函数。
    """

    async def _handler(raw_args: dict[str, Any], ctx: TurnContext) -> str:
        if "_parse_error" in raw_args:
            raise ModelBehaviorError(
                f"Malformed JSON arguments for MCP tool '{exposed_name}': {raw_args['_parse_error']}"
            )
        # 内部 RPC 超时略大于 Runner 的 ctx.config.tool_timeout_sec，保证在 Runner 内运行时
        # 优先由 Runner.wait_for 触发标准 ToolTimeoutError 与 Trace(timed_out=True)，同时
        # 允许调大 RunConfig.tool_timeout_sec 覆盖 client 默认短超时。
        rpc_timeout = (
            max(client.default_timeout_sec, ctx.config.tool_timeout_sec + 1.0)
            if ctx.config.tool_timeout_sec > 0
            else client.default_timeout_sec
        )
        result = await client.call_tool(remote_name, raw_args, timeout_sec=rpc_timeout)
        if result.is_error:
            err_detail = result.text or "MCP server returned isError=true without details."
            raise MCPError(
                f"MCP tool '{remote_name}' returned error: {err_detail}",
                server_name=client.name,
            )
        return result.text

    return _handler


async def mcp_tools_to_specs(
    client: MCPServerClient,
    *,
    allowlist: Iterable[str] | None = None,
    denylist: Iterable[str] | None = None,
    tool_filter: MCPToolFilter | None = None,
    name_prefix: str = "",
    default_risk: ToolRisk = "exec_sandbox",
    default_idempotency: ToolIdempotency = "non_idempotent",
    risk_overrides: Mapping[str, ToolRisk] | None = None,
    idempotency_overrides: Mapping[str, ToolIdempotency] | None = None,
    strict_json_schema: bool = False,
    force_refresh: bool = False,
) -> list[ToolSpec]:
    """将已连接的 `MCPServerClient` 暴露的工具转换为标准 `ToolSpec` 列表。

    默认以保守安全策略生成工具元数据（`risk="exec_sandbox"`、`idempotency="non_idempotent"`、
    `strict_json_schema=False`），以兼容第三方 MCP Server 的自由 JSON Schema 并防止未知副作用被并发执行。

    Args:
        client: 已完成握手的 `MCPServerClient` 实例。
        allowlist: 可选白名单（按原始 MCP 工具名匹配），与 `tool_filter` 互斥。
        denylist: 可选黑名单（按原始 MCP 工具名匹配），与 `tool_filter` 互斥。
        tool_filter: 可选预构造的 `MCPToolFilter` 实例，与 `allowlist`/`denylist` 互斥。
        name_prefix: 暴露给 LLM 的工具名前缀；远端 RPC 仍始终发送原始工具名。
        default_risk: 未在 `risk_overrides` 命中时的默认风险等级。
        default_idempotency: 未在 `idempotency_overrides` 命中时的默认幂等性。
        risk_overrides: 工具级风险等级覆写表（按原始名优先、前缀暴露名次之查找）。
        idempotency_overrides: 工具级幂等性覆写表（按原始名优先、前缀暴露名次之查找）。
        strict_json_schema: 是否通过 `ensure_strict_json_schema` 规整参数 Schema；默认 `False`。
        force_refresh: 是否跳过本地工具列表缓存强制向服务端重新拉取。

    Returns:
        可直接传入 `Agent(tools=...)` 的标准 `ToolSpec` 列表。

    Raises:
        UserError: 同时指定 `tool_filter` 与 `allowlist`/`denylist`，或开启严格 Schema 校验失败时抛出。
        MCPError: 客户端未连接或远端 `tools/list` 调用失败时抛出。
    """
    if tool_filter is not None and (allowlist is not None or denylist is not None):
        raise UserError(
            "Cannot specify 'tool_filter' together with 'allowlist' or 'denylist'."
        )

    effective_filter = (
        tool_filter
        if tool_filter is not None
        else MCPToolFilter.from_iterables(allowlist=allowlist, denylist=denylist)
    )
    tool_defs = await client.list_tools(force_refresh=force_refresh)

    specs: list[ToolSpec] = []
    for tool_def in tool_defs:
        if not effective_filter.allows(tool_def.name):
            continue

        exposed_name = f"{name_prefix}{tool_def.name}"

        risk = default_risk
        if risk_overrides is not None:
            if tool_def.name in risk_overrides:
                risk = risk_overrides[tool_def.name]
            elif exposed_name in risk_overrides:
                risk = risk_overrides[exposed_name]

        idempotency = default_idempotency
        if idempotency_overrides is not None:
            if tool_def.name in idempotency_overrides:
                idempotency = idempotency_overrides[tool_def.name]
            elif exposed_name in idempotency_overrides:
                idempotency = idempotency_overrides[exposed_name]

        raw_schema = (
            copy.deepcopy(tool_def.input_schema)
            if tool_def.input_schema
            else {"type": "object", "properties": {}}
        )
        parameters = ensure_strict_json_schema(raw_schema) if strict_json_schema else raw_schema

        specs.append(
            ToolSpec(
                name=exposed_name,
                description=tool_def.description,
                parameters=parameters,
                risk=risk,
                idempotency=idempotency,
                handler=_make_mcp_tool_handler(
                    client,
                    remote_name=tool_def.name,
                    exposed_name=exposed_name,
                ),
                strict_json_schema=strict_json_schema,
            )
        )

    return specs


class MCPToolkit:
    """多 `MCPServerClient` 统一上下文管理器：负责连接、合并校验 `ToolSpec` 并在退出时可靠释放。

    架构与可靠性不变量：
      1. 连接与合并具备原子回滚：`connect()` 中任意客户端连接失败或出现跨 Server 工具重名
         （抛 `UserError`）时，自动逆序关闭本次已连接的全部客户端，不泄漏子进程或连接池。
      2. 隔离 `Agent` 状态：通过 `toolkit.tools` 向 `Agent` 仅提供纯 `list[ToolSpec]`，
         退出 `async with MCPToolkit(...)` 即完成全部底层传输回收。
      3. `aclose()` 幂等且单点容错：按逆序释放全部客户端，单个客户端关闭报错记录告警并继续
         释放其余客户端（绝不吞掉 `asyncio.CancelledError`）。
    """

    def __init__(
        self,
        clients: Sequence[MCPServerClient],
        *,
        allowlist: Iterable[str] | None = None,
        denylist: Iterable[str] | None = None,
        filters: Mapping[str, MCPToolFilter] | None = None,
        prefixes: Mapping[str, str] | None = None,
        prefix_by_client_name: bool = False,
        default_risk: ToolRisk = "exec_sandbox",
        default_idempotency: ToolIdempotency = "non_idempotent",
        risk_overrides: Mapping[str, ToolRisk] | None = None,
        idempotency_overrides: Mapping[str, ToolIdempotency] | None = None,
        strict_json_schema: bool = False,
    ) -> None:
        """初始化多 Server MCP 工具集生命周期管理器。

        Args:
            clients: 待托管的 `MCPServerClient` 序列。
            allowlist: toolkit 级默认白名单（当客户端未在 `filters` 单独指定时生效）。
            denylist: toolkit 级默认黑名单（当客户端未在 `filters` 单独指定时生效）。
            filters: 按 `client.name` 索引的独立工具过滤器覆写映射。
            prefixes: 按 `client.name` 索引的工具名前缀覆写映射（优先级高于 `prefix_by_client_name`）。
            prefix_by_client_name: 未在 `prefixes` 指定时，是否自动添加 `f"{client.name}__"` 前缀。
            default_risk: 所有合并工具的默认风险等级。
            default_idempotency: 所有合并工具的默认幂等性。
            risk_overrides: 跨客户端共享的风险等级覆写表（按原始名或暴露名匹配）。
            idempotency_overrides: 跨客户端共享的幂等性覆写表（按原始名或暴露名匹配）。
            strict_json_schema: 是否启用 OpenAI strict JSON Schema 规整，默认 `False`。
        """
        self._clients: tuple[MCPServerClient, ...] = tuple(clients)
        self._default_filter = MCPToolFilter.from_iterables(
            allowlist=allowlist,
            denylist=denylist,
        )
        self._filters: dict[str, MCPToolFilter] = dict(filters) if filters is not None else {}
        self._prefixes: dict[str, str] = dict(prefixes) if prefixes is not None else {}
        self._prefix_by_client_name = prefix_by_client_name
        self._default_risk = default_risk
        self._default_idempotency = default_idempotency
        self._risk_overrides: dict[str, ToolRisk] = (
            dict(risk_overrides) if risk_overrides is not None else {}
        )
        self._idempotency_overrides: dict[str, ToolIdempotency] = (
            dict(idempotency_overrides) if idempotency_overrides is not None else {}
        )
        self._strict_json_schema = strict_json_schema
        # 已完成去重校验的合并 ToolSpec 缓存
        self._tools: list[ToolSpec] = []
        self._closed = False

    @property
    def clients(self) -> tuple[MCPServerClient, ...]:
        """受托管的全部 `MCPServerClient` 不可变元组。"""
        return self._clients

    @property
    def tools(self) -> list[ToolSpec]:
        """返回已合并的 `ToolSpec` 列表浅拷贝（可直接传入 `Agent(tools=...)`）。"""
        return list(self._tools)

    async def connect(self) -> list[ToolSpec]:
        """依次连接未连接的客户端、加载并校验合并全部工具集；任一步失败自动回滚关闭。

        Returns:
            已校验无重名的合并 `ToolSpec` 列表浅拷贝。

        Raises:
            UserError: 跨客户端存在重复暴露工具名或严格 Schema 校验失败时抛出。
            MCPError: 任一客户端连接或拉取工具失败时抛出。
        """
        self._closed = False
        try:
            for client in self._clients:
                if not client.is_connected:
                    await client.connect()
            self._tools = await self._build_merged_tools(force_refresh=False)
            return list(self._tools)
        except BaseException:
            await self.aclose()
            raise

    async def refresh_tools(self) -> list[ToolSpec]:
        """强制刷新所有已连接客户端的工具缓存并重建合并列表。

        Returns:
            刷新后的合并 `ToolSpec` 列表浅拷贝。

        Raises:
            MCPError: 工具集已关闭或任一客户端未连接/拉取失败时抛出。
            UserError: 刷新后出现重复暴露工具名时抛出。
        """
        if self._closed:
            raise MCPError("Cannot refresh tools on a closed MCPToolkit.")
        self._tools = await self._build_merged_tools(force_refresh=True)
        return list(self._tools)

    async def aclose(self) -> None:
        """幂等按逆序关闭全部客户端；单个客户端关闭异常不阻塞其余客户端释放。"""
        if self._closed:
            return
        self._closed = True
        self._tools = []
        # 逆序释放各客户端；仅捕获常规 Exception，绝不吞掉 asyncio.CancelledError
        for client in reversed(self._clients):
            try:
                await client.aclose()
            except Exception:
                _logger.warning(
                    "Failed to close MCPServerClient '%s' during MCPToolkit teardown.",
                    client.name,
                    exc_info=True,
                )

    async def __aenter__(self) -> MCPToolkit:
        """异步上下文入口：自动连接全部客户端并加载合并工具集。"""
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        """异步上下文出口：保证逆序幂等释放全部客户端连接与子进程。"""
        await self.aclose()

    async def _build_merged_tools(self, *, force_refresh: bool) -> list[ToolSpec]:
        """遍历全部客户端执行过滤、前缀拼接与跨 Server 重名 Fail-Fast 校验。"""
        merged: list[ToolSpec] = []
        seen_names: set[str] = set()

        for client in self._clients:
            if client.name in self._prefixes:
                prefix = self._prefixes[client.name]
            elif self._prefix_by_client_name:
                prefix = f"{client.name}__"
            else:
                prefix = ""

            client_filter = self._filters.get(client.name, self._default_filter)
            specs = await mcp_tools_to_specs(
                client,
                tool_filter=client_filter,
                name_prefix=prefix,
                default_risk=self._default_risk,
                default_idempotency=self._default_idempotency,
                risk_overrides=self._risk_overrides,
                idempotency_overrides=self._idempotency_overrides,
                strict_json_schema=self._strict_json_schema,
                force_refresh=force_refresh,
            )
            for spec in specs:
                if spec.name in seen_names:
                    raise UserError(
                        f"Duplicate MCP tool name '{spec.name}' detected from client '{client.name}'. "
                        "Configure 'prefixes' or set 'prefix_by_client_name=True' to disambiguate."
                    )
                seen_names.add(spec.name)
                merged.append(spec)

        return merged
