"""声明式 `@function_tool` 装饰器与工具参数 JSON Schema 生成器。

核心职责与设计不变量：
  1. 反射 Python 函数签名、类型注解与 Google/Sphinx docstring，动态构造 Pydantic 校验模型。
  2. 若首个参数标注为 `TurnContext`，自动从 LLM 可见 Schema 中隐藏，并在调用时由运行时注入。
  3. 默认通过 `ensure_strict_json_schema` 规整为 OpenAI strict Schema，并携带 `risk` 与
     `idempotency` 元数据供下游护栏、审批流与 WAL 账本消费。
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Any, get_args, get_origin, get_type_hints, overload

from pydantic import BaseModel, Field, ValidationError, create_model
from pydantic.fields import FieldInfo

from src.core.exceptions import ModelBehaviorError, UserError
from src.core.strict_schema import ensure_strict_json_schema
from src.core.types import ToolIdempotency, ToolRisk, ToolSpec, TurnContext

# 轻量级无外部依赖的 Google/Sphinx docstring 段落与参数说明解析正则
_GOOGLE_SECTION_RE = re.compile(r"^(Args|Arguments|Parameters|Returns|Raises|Yields|Note|Notes):\s*$")
_GOOGLE_PARAM_RE = re.compile(r"^\s+([a-zA-Z_][a-zA-Z0-9_]*)(?:\s*\([^)]*\))?\s*:\s*(.*)$")
_SPHINX_PARAM_RE = re.compile(r"^:param\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*:\s*(.*)$")


@dataclass(frozen=True)
class FuncDocumentation:
    """从函数 docstring 中提取的摘要与逐参数描述。"""

    name: str
    description: str
    param_descriptions: dict[str, str]


@dataclass(frozen=True)
class FuncSchema:
    """由 Python 函数推导出的参数校验模型、OpenAI JSON Schema 与上下文注入元信息。

    Attributes:
        name: 暴露给 LLM 的工具名称。
        description: 暴露给 LLM 的工具功能说明。
        params_model: 动态生成的 Pydantic 参数校验模型。
        params_json_schema: 已按需严格化的参数 JSON Schema。
        signature: 原函数签名，用于将校验结果还原为位置/关键字调用参数。
        takes_context: 首参是否为运行时自动注入的 `TurnContext`。
        strict_json_schema: 是否启用 OpenAI strict 模式规整。
    """

    name: str
    description: str
    params_model: type[BaseModel]
    params_json_schema: dict[str, Any]
    signature: inspect.Signature
    takes_context: bool = False
    strict_json_schema: bool = True

    def to_call_args(self, data: BaseModel) -> tuple[list[Any], dict[str, Any]]:
        """将校验通过的 Pydantic 模型字段还原为原函数所需的 `(positional_args, keyword_args)`。"""
        positional: list[Any] = []
        keyword: dict[str, Any] = {}
        for idx, (param_name, param) in enumerate(self.signature.parameters.items()):
            if self.takes_context and idx == 0:
                continue
            value = getattr(data, param_name)
            if param.kind in (param.POSITIONAL_ONLY, param.POSITIONAL_OR_KEYWORD):
                positional.append(value)
            else:
                keyword[param_name] = value
        return positional, keyword


def parse_func_docstring(func: Callable[..., Any]) -> FuncDocumentation:
    """解析函数摘要与 Google/Sphinx 风格参数说明（零外部依赖）。"""
    raw_doc = inspect.getdoc(func)
    if not raw_doc:
        return FuncDocumentation(name=func.__name__, description="", param_descriptions={})

    lines = raw_doc.splitlines()
    summary_lines: list[str] = []
    param_descriptions: dict[str, str] = {}

    in_args_section = False
    current_param: str | None = None
    reached_section = False

    for line in lines:
        stripped = line.strip()

        sphinx_match = _SPHINX_PARAM_RE.match(stripped)
        if sphinx_match:
            reached_section = True
            in_args_section = False
            current_param = sphinx_match.group(1)
            param_descriptions[current_param] = sphinx_match.group(2).strip()
            continue

        section_match = _GOOGLE_SECTION_RE.match(stripped)
        if section_match:
            reached_section = True
            in_args_section = section_match.group(1) in ("Args", "Arguments", "Parameters")
            current_param = None
            continue

        if stripped.startswith((":return", ":rtype", ":raises")):
            reached_section = True
            in_args_section = False
            current_param = None
            continue

        if in_args_section:
            param_match = _GOOGLE_PARAM_RE.match(line)
            if param_match:
                current_param = param_match.group(1)
                param_descriptions[current_param] = param_match.group(2).strip()
            elif current_param and stripped:
                param_descriptions[current_param] = (
                    f"{param_descriptions[current_param]} {stripped}".strip()
                )
            continue

        if not reached_section:
            summary_lines.append(line)

    description = "\n".join(summary_lines).strip()
    return FuncDocumentation(
        name=func.__name__,
        description=description,
        param_descriptions=param_descriptions,
    )


def _is_context_annotation(annotation: Any) -> bool:
    """判断参数注解是否指向 `TurnContext`（兼容延迟求值字符串注解与 `Annotated` 包装）。"""
    if annotation is TurnContext:
        return True
    if isinstance(annotation, str):
        return annotation.split(".")[-1] == "TurnContext"
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return bool(args) and _is_context_annotation(args[0])
    return False


def _collect_localns(func: Callable[..., Any]) -> dict[str, Any]:
    """收集调用栈与闭包命名空间，确保开启 PEP 563 字符串注解时局部 Pydantic 模型仍可解析。"""
    ns: dict[str, Any] = {}
    # 向上回溯最多 8 层调用帧（近层覆盖远层），并在 finally 中显式释放 frame 引用防循环引用
    frame = inspect.currentframe()
    try:
        frames: list[Any] = []
        cur = frame.f_back if frame is not None else None
        for _ in range(8):
            if cur is None:
                break
            frames.append(cur)
            cur = cur.f_back
        for fr in reversed(frames):
            ns.update(fr.f_locals)
    finally:
        del frame

    with contextlib.suppress(Exception):
        closure = inspect.getclosurevars(func)
        ns.update(closure.globals)
        ns.update(closure.nonlocals)
    return ns


def _resolve_type_hints(func: Callable[..., Any]) -> dict[str, Any]:
    localns = _collect_localns(func)
    try:
        return get_type_hints(func, localns=localns, include_extras=True)
    except Exception:
        return {}


def build_function_schema(
    func: Callable[..., Any],
    *,
    name_override: str | None = None,
    description_override: str | None = None,
    strict_json_schema: bool = True,
) -> FuncSchema:
    """根据函数签名与注解构建 Pydantic 参数校验模型与 JSON Schema。

    Args:
        func: 待封装的同步或异步 Python 可调用对象。
        name_override: 可选自定义工具名，默认使用 `func.__name__`。
        description_override: 可选自定义工具描述，默认提取自函数 docstring 摘要。
        strict_json_schema: 是否通过 `ensure_strict_json_schema` 规整参数 Schema。

    Returns:
        包含校验模型、JSON Schema 及 `TurnContext` 检测标记的 `FuncSchema`。

    Raises:
        UserError: 函数包含 `*args` / `**kwargs` 或严格 Schema 规整失败时抛出。
    """
    sig = inspect.signature(func)#获取函数签名,参数默认值
    doc = parse_func_docstring(func)#解析函数注释
    hints = _resolve_type_hints(func)#把标的参数类型变成真正的python对象

    tool_name = name_override or func.__name__
    description = description_override if description_override is not None else doc.description

    # 识别并剥离首参 TurnContext：该参数由 Runner 注入，绝不暴露给 LLM，看成内部档案，防作弊、保安全（最核心）
    params = list(sig.parameters.items())
    takes_context = False
    if params:
        first_name, first_param = params[0]
        first_ann = hints.get(first_name, first_param.annotation)
        if _is_context_annotation(first_ann):
            takes_context = True
            params = params[1:]

    fields: dict[str, Any] = {}
    for param_name, param in params:#把拿到的参数默认值、注释、类型变成pydantic的字段
        if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD):
            raise UserError(
                f"Tool '{tool_name}' uses *{param_name} / **{param_name}, "
                "which is unsupported for structured tool schemas. Declare explicit parameters instead."
            )

        raw_ann = hints.get(param_name, param.annotation)
        if raw_ann is inspect.Parameter.empty:
            raw_ann = Any

        param_desc = doc.param_descriptions.get(param_name)
        has_field_info = False
        if get_origin(raw_ann) is Annotated:
            has_field_info = any(isinstance(meta, FieldInfo) for meta in get_args(raw_ann)[1:])

        default_val: Any = ... if param.default is inspect.Parameter.empty else param.default

        if has_field_info:
            fields[param_name] = (raw_ann, default_val)
        elif param_desc:
            fields[param_name] = (raw_ann, Field(default=default_val, description=param_desc))
        else:
            fields[param_name] = (raw_ann, default_val)

    params_model = create_model(f"{tool_name}_Args", **fields)
    raw_schema = params_model.model_json_schema()
    raw_schema.pop("title", None)
    json_schema = ensure_strict_json_schema(raw_schema) if strict_json_schema else raw_schema

    return FuncSchema(
        name=tool_name,
        description=description,
        params_model=params_model,
        params_json_schema=json_schema,
        signature=sig,
        takes_context=takes_context,
        strict_json_schema=strict_json_schema,
    )


def serialize_tool_output(result: Any) -> str:
    """将工具返回的任意 Python 对象序列化为可回填给 LLM 的文本（优先保留合法 JSON 结构）。"""
    if result is None:
        return ""
    if isinstance(result, str):
        return result
    if isinstance(result, BaseModel):
        return result.model_dump_json()
    if isinstance(result, (dict, list, tuple, bool, int, float)):
        return json.dumps(result, ensure_ascii=False)
    return str(result)


def to_openai_tool_schema(spec: ToolSpec, *, include_strict: bool = False) -> dict[str, Any]:
    """将 `ToolSpec` 转换为 OpenAI Chat Completions `tools` 协议条目。"""
    fn_def: dict[str, Any] = {
        "name": spec.name,
        "description": spec.description,
        "parameters": spec.parameters,
    }
    if include_strict and spec.strict_json_schema:
        fn_def["strict"] = True
    return {"type": "function", "function": fn_def}


@overload
def function_tool(func: Callable[..., Any]) -> ToolSpec: ...#Callable[..., Any]任意函数


@overload
def function_tool(
    *,
    name: str | None = None,
    description: str | None = None,
    risk: ToolRisk = "read_only",
    idempotency: ToolIdempotency = "idempotent",
    strict_json_schema: bool = True,
    run_in_thread: bool = True,
) -> Callable[[Callable[..., Any]], ToolSpec]: ...


def function_tool(
    func: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
    risk: ToolRisk = "read_only",
    idempotency: ToolIdempotency = "idempotent",#幂等性
    strict_json_schema: bool = True,
    run_in_thread: bool = True,
) -> ToolSpec | Callable[[Callable[..., Any]], ToolSpec]:
    """将同步或异步 Python 函数装饰为带强类型校验的 `ToolSpec`。

    支持 `@function_tool` 与 `@function_tool(name=..., risk=..., idempotency=...)` 两种用法。
    若首参标注为 `TurnContext`，运行时会自动注入且不出现在 LLM 的参数 Schema 中；
    模型入参损坏或类型校验失败时抛出 `ModelBehaviorError`，由 `Runner` 回告模型自愈。
    """

    def _decorate(fn: Callable[..., Any]) -> ToolSpec:
        schema = build_function_schema(#函数说明
            fn,
            name_override=name,
            description_override=description,
            strict_json_schema=strict_json_schema,
        )
        is_async = inspect.iscoroutinefunction(fn)

        async def _handler(raw_args: dict[str, Any], ctx: TurnContext) -> str:
            if "_parse_error" in raw_args:#检查JSON格式
                raise ModelBehaviorError(
                    f"Malformed JSON arguments for tool '{schema.name}': {raw_args['_parse_error']}"
                )
            try:
                validated = schema.params_model.model_validate(raw_args)#检查参数类型
            except ValidationError as exc:
                raise ModelBehaviorError(
                    f"Invalid arguments for tool '{schema.name}': {exc.errors()}"
                ) from exc

            pos_args, kw_args = schema.to_call_args(validated)
            if schema.takes_context:
                pos_args = [ctx, *pos_args]

            if is_async:
                result = await fn(*pos_args, **kw_args)#执行Fn
            elif run_in_thread:
                result = await asyncio.to_thread(fn, *pos_args, **kw_args)
            else:
                result = fn(*pos_args, **kw_args)
            return serialize_tool_output(result)

        return ToolSpec(
            name=schema.name,
            description=schema.description,
            parameters=schema.params_json_schema,
            risk=risk,
            idempotency=idempotency,
            handler=_handler,
            strict_json_schema=strict_json_schema,
        )

    if func is not None:
        return _decorate(func)
    return _decorate
