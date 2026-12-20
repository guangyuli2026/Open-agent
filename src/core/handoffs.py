"""多 Agent Handoff（控制权交接）原语与会话历史过滤器。

核心机制与设计不变量：
  1. 将目标 `Agent` 暴露为标准函数工具（默认命名为 `transfer_to_<agent_name>`），
     复用模型的原生 function calling 能力完成平滑路由切换。
  2. 支持通过 `input_type` 声明结构化交接载荷（基于 Pydantic `TypeAdapter` 校验），
     并配合 `on_handoff` 回调在切换前执行业务副作用或审计记录。
  3. 支持 `input_filter`（如内置 `remove_all_tools`）在交接瞬间裁剪噪声历史，
     并通过 `resolve_handoffs` 在模型调用前检测普通工具与 Handoff 的重名冲突。
"""

from __future__ import annotations

import hashlib
import inspect
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from pydantic import TypeAdapter, ValidationError

from src.core.exceptions import ModelBehaviorError, UserError
from src.core.strict_schema import ensure_strict_json_schema
from src.core.types import Agent, Message, TurnContext

# 规整 Handoff 工具名时的非法字符集，确保兼容 OpenAI function 命名规范
_NON_IDENT_RE = re.compile(r"[^a-zA-Z0-9_-]+")


@dataclass(frozen=True)
class HandoffInputData:
    """交接发生前传递给 `input_filter` 的会话快照视图。"""

    source_agent: str
    target_agent: str
    messages: list[Message]


HandoffInputFilter = Callable[[HandoffInputData], list[Message]]
OnHandoffCallback = Callable[..., Any]


def normalize_handoff_tool_name(agent_name: str) -> str:
    """将 Agent 名称规整为合法的 ASCII OpenAI 函数工具名（最长 64 字符）。

    对于纯非 ASCII 名称（如中文 Agent 名），回退为稳定 SHA-1 前缀哈希 `transfer_to_agent_<hash>`。
    """
    slug = _NON_IDENT_RE.sub("_", agent_name.strip()).strip("_").lower()
    if not slug:
        digest = hashlib.sha1(agent_name.encode("utf-8")).hexdigest()[:8]
        slug = f"agent_{digest}"
    name = f"transfer_to_{slug}"
    return name[:64]


def default_handoff_description(agent: Agent) -> str:
    """构建暴露给路由模型的默认 Handoff 工具描述（自动拼接 `agent.handoff_description`）。"""
    base = f"Handoff to the {agent.name} agent to handle the request."
    if agent.handoff_description:
        return f"{base} {agent.handoff_description}"
    return base


def remove_all_tools(data: HandoffInputData) -> list[Message]:
    """内置历史过滤器：在交接时剥离所有 `role="tool"` 及中间工具调用记录。

    保留用户消息与 `assistant` 正文回复（若带 `tool_calls` 的消息含正文，则仅保留正文副本），
    避免上游 Agent 的工具噪声污染下游专家 Agent 的上下文窗口。
    """
    filtered: list[Message] = []
    for msg in data.messages:
        if msg.role == "tool":
            continue
        if msg.role == "assistant" and msg.tool_calls:
            if msg.content:
                filtered.append(Message(role="assistant", content=msg.content, name=msg.name))
            continue
        filtered.append(msg)
    return filtered


@dataclass(frozen=True)
class Handoff:
    """已编译的 Handoff 交接描述，在模型侧以标准 function tool 形式呈现。

    Attributes:
        target_agent: 交接完成后的下一个活跃 `Agent`。
        tool_name: 暴露给 LLM 的交接工具名。
        tool_description: 暴露给 LLM 的路由意图说明。
        input_json_schema: 交接载荷参数 JSON Schema（无载荷时为空对象 Schema）。
        on_invoke_handoff: 校验载荷并执行 `on_handoff` 回调后返回目标 `Agent` 的异步入口。
        input_filter: 可选历史消息过滤器，在切换 `active_agent` 前重塑 `snapshot.messages`。
        strict_json_schema: 是否启用 OpenAI strict 模式规整。
    """

    target_agent: Agent
    tool_name: str
    tool_description: str
    input_json_schema: dict[str, Any]
    on_invoke_handoff: Callable[[TurnContext, dict[str, Any]], Awaitable[Agent]]
    input_filter: HandoffInputFilter | None = None
    strict_json_schema: bool = True

    def to_openai_tool_schema(self, *, include_strict: bool = False) -> dict[str, Any]:
        """将当前 `Handoff` 序列化为 OpenAI Chat Completions `tools` 协议条目。"""
        fn_def: dict[str, Any] = {
            "name": self.tool_name,
            "description": self.tool_description,
            "parameters": self.input_json_schema,
        }
        if include_strict and self.strict_json_schema:
            fn_def["strict"] = True
        return {"type": "function", "function": fn_def}


def handoff(
    agent: Agent,
    *,
    tool_name_override: str | None = None,
    tool_description_override: str | None = None,
    on_handoff: OnHandoffCallback | None = None,
    input_type: type[Any] | None = None,
    input_filter: HandoffInputFilter | None = None,
    strict_json_schema: bool = True,
) -> Handoff:
    """将目标 `Agent` 包装为可定制载荷、回调与历史过滤器的 `Handoff` 对象。

    Args:
        agent: 交接目标 `Agent`。
        tool_name_override: 可选自定义交接工具名。
        tool_description_override: 可选自定义交接工具描述。
        on_handoff: 交接触发时的同步或异步回调；设置 `input_type` 时必须接收 `(ctx, input_data)`，
            否则必须接收 `(ctx)`。
        input_type: 可选结构化交接载荷类型（支持 Pydantic `TypeAdapter` 兼容类型）。
        input_filter: 可选交接历史消息过滤器。
        strict_json_schema: 是否通过 `ensure_strict_json_schema` 规整载荷 Schema。

    Returns:
        可直接挂载到 `Agent.handoffs` 的 `Handoff` 实例。

    Raises:
        UserError: `input_type` 与 `on_handoff` 签名不匹配或 Schema 严格化失败时抛出。
    """
    if input_type is not None and on_handoff is None:
        raise UserError("`on_handoff` callback must be provided when `input_type` is set.")

    type_adapter: TypeAdapter[Any] | None = None
    raw_schema: dict[str, Any] = {}

    if input_type is not None:
        assert on_handoff is not None
        sig = inspect.signature(on_handoff)
        if len(sig.parameters) != 2:
            raise UserError("`on_handoff` must accept exactly 2 arguments (ctx, input_data) when input_type is set.")
        type_adapter = TypeAdapter(input_type)
        raw_schema = type_adapter.json_schema()
        raw_schema.pop("title", None)
    elif on_handoff is not None:
        sig = inspect.signature(on_handoff)
        if len(sig.parameters) != 1:
            raise UserError("`on_handoff` must accept exactly 1 argument (ctx) when input_type is omitted.")

    input_json_schema = ensure_strict_json_schema(raw_schema) if strict_json_schema else raw_schema
    tool_name = tool_name_override or normalize_handoff_tool_name(agent.name)
    tool_description = tool_description_override or default_handoff_description(agent)

    async def _invoke(ctx: TurnContext, raw_args: dict[str, Any]) -> Agent:
        if type_adapter is not None and on_handoff is not None:
            if "_parse_error" in raw_args:
                raise ModelBehaviorError(
                    f"Malformed JSON arguments for handoff '{tool_name}': {raw_args['_parse_error']}"
                )
            try:
                validated = type_adapter.validate_python(raw_args)
            except ValidationError as exc:
                raise ModelBehaviorError(
                    f"Invalid handoff payload for '{tool_name}': {exc.errors()}"
                ) from exc
            maybe_coro = on_handoff(ctx, validated)
            if inspect.isawaitable(maybe_coro):
                await maybe_coro
        elif on_handoff is not None:
            maybe_coro = on_handoff(ctx)
            if inspect.isawaitable(maybe_coro):
                await maybe_coro
        return agent

    return Handoff(
        target_agent=agent,
        tool_name=tool_name,
        tool_description=tool_description,
        input_json_schema=input_json_schema,
        on_invoke_handoff=_invoke,
        input_filter=input_filter,
        strict_json_schema=strict_json_schema,
    )


def resolve_handoffs(agent: Agent) -> list[Handoff]:
    """规整 `agent.handoffs`（统一包装裸 `Agent` 与 `Handoff`），并检测与普通工具的重名冲突。"""
    resolved: list[Handoff] = []
    seen_names: set[str] = {spec.name for spec in agent.tools}

    for entry in agent.handoffs:
        item = entry if isinstance(entry, Handoff) else handoff(entry)
        if item.tool_name in seen_names:
            raise UserError(
                f"Agent '{agent.name}' has duplicate tool/handoff name '{item.tool_name}'."
            )
        seen_names.add(item.tool_name)
        resolved.append(item)

    return resolved
