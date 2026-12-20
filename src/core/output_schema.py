"""结构化输出 Schema 编译、容错 JSON 提取与 Pydantic 校验模块。

架构位置：
  位于 `src/core/` 核心契约与 `Runner` 执行引擎之间，为 `Agent.output_type` 提供
  端到端的结构化输出闭环：
  1. 编译阶段（`build_output_schema`）：Fail-Fast 校验 `pydantic.BaseModel` 子类，
     生成原始 JSON Schema 并尝试经 `ensure_strict_json_schema` 严格化；遇到开放字典
     等不兼容严格模式的模型时平滑降级（`strict_json_schema=None`），交由 `Runner`
     自动切换为动态 system prompt 注入。
  2. 请求阶段：`to_openai_response_format` 生成原生 `response_format`；
     `build_prompt_instruction` 生成按 key 排序、字节级稳定的指令以命中 Prompt Cache。
  3. 响应阶段：`extract_json_payload` 兼容纯 JSON、Markdown 围栏代码块与文本包裹场景；
     `validate_text` 校验后以 `model_dump(mode="json")` 产出 JSON 兼容结构供快照与 WAL 持久化。
"""

from __future__ import annotations

import copy
import json
import re
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ValidationError

from src.core.exceptions import OutputValidationError, UserError
from src.core.strict_schema import ensure_strict_json_schema

# 规整 OpenAI response_format.json_schema.name 的非法字符集（仅允许 [a-zA-Z0-9_-]）
_SCHEMA_NAME_RE = re.compile(r"[^a-zA-Z0-9_-]+")
# 匹配 Markdown 围栏代码块（兼容 ```json / ```JSON / 无语言标记）
_FENCED_BLOCK_RE = re.compile(r"```(json|JSON)?\s*\n?(.*?)\n?\s*```", re.DOTALL)
# 校验错误摘要的条数与总长度上限，防止过长错误淹没自愈重试上下文
_MAX_VALIDATION_ERROR_ITEMS = 8
_MAX_VALIDATION_ERROR_CHARS = 1000


def _normalize_schema_name(model_cls: type[BaseModel]) -> str:
    """将 Pydantic 模型类名规整为合法的 OpenAI `json_schema.name`（最长 64 字符）。"""
    normalized = _SCHEMA_NAME_RE.sub("_", model_cls.__name__).strip("_")[:64]
    return normalized or "structured_output"


def _format_validation_error(schema_name: str, exc: ValidationError) -> str:
    """将 Pydantic `ValidationError` 提炼为精简、可指导模型自愈纠偏的错误摘要。

    Args:
        schema_name: 目标结构化输出 Schema 名称。
        exc: Pydantic 抛出的原始校验异常。

    Returns:
        最多保留 8 条明细、总长不超过 1000 字符的错误摘要文本。
    """
    errors = exc.errors(include_url=False)
    lines: list[str] = []
    for err in errors[:_MAX_VALIDATION_ERROR_ITEMS]:
        loc = ".".join(str(part) for part in err.get("loc", ())) or "<root>"
        msg = err.get("msg", "validation error")
        err_type = err.get("type", "value_error")
        lines.append(f"- {loc}: {msg} ({err_type})")

    if len(errors) > _MAX_VALIDATION_ERROR_ITEMS:
        omitted = len(errors) - _MAX_VALIDATION_ERROR_ITEMS
        lines.append(f"- ... ({omitted} more errors omitted)")

    summary = f"Output validation failed for '{schema_name}':\n" + "\n".join(lines)
    if len(summary) > _MAX_VALIDATION_ERROR_CHARS:
        return summary[: _MAX_VALIDATION_ERROR_CHARS - 3] + "..."
    return summary


def extract_json_payload(raw_text: str) -> str:
    """从模型原始文本中按确定优先级容错提取 JSON 字符串。

    提取顺序：
      1. 去除首尾空白；空串直接返回 `""`。
      2. 纯 JSON 快速路径：`json.loads` 直接通过则返回原文。
      3. Markdown 围栏代码块：优先返回首个能通过 `json.loads` 的块（`json` 标记块优先）；
         若所有围栏块均有语法错误，返回首个优先块去空白正文以保留精确语法报错位置。
      4. 文本包裹裸 JSON 对象兜底：扫描 `"{"` 并通过 `JSONDecoder.raw_decode` 提取首个完整对象。
      5. 均未命中时原样返回去空白文本，交由后续校验器生成明确错误。

    Args:
        raw_text: 模型本轮输出的原始文本。

    Returns:
        提取出的候选 JSON 字符串（可能为空串或非法 JSON，供 `validate_text` 统一校验）。
    """
    text = raw_text.strip()
    if not text:
        return ""

    # Step 2: 纯 JSON 快速路径
    try:
        json.loads(text)
        return text
    except json.JSONDecodeError:
        pass

    # Step 3: Markdown 围栏代码块提取（区分显式 json 标记与无标记块）
    tagged_blocks: list[str] = []
    untagged_blocks: list[str] = []
    for match in _FENCED_BLOCK_RE.finditer(text):
        body = match.group(2).strip()
        if match.group(1) is not None:
            tagged_blocks.append(body)
        else:
            untagged_blocks.append(body)

    ordered_blocks = [*tagged_blocks, *untagged_blocks]
    if ordered_blocks:
        for block in ordered_blocks:
            if not block:
                continue
            try:
                json.loads(block)
                return block
            except json.JSONDecodeError:
                continue
        return ordered_blocks[0]

    # Step 4: 文本包裹的裸 JSON 对象兜底（避免误伤 JSON 字符串内部花括号）
    decoder = json.JSONDecoder()
    search_pos = 0
    while True:
        brace_idx = text.find("{", search_pos)
        if brace_idx == -1:
            break
        try:
            obj, end_idx = decoder.raw_decode(text, brace_idx)
        except json.JSONDecodeError:
            search_pos = brace_idx + 1
            continue
        if isinstance(obj, dict):
            return text[brace_idx:end_idx]
        search_pos = brace_idx + 1

    # Step 5: 原样回退交由校验器报错
    return text


@dataclass(frozen=True)
class OutputSchema:
    """封装 `Agent.output_type` 的 Schema 生成、原生格式构建、JSON 提取与 Pydantic 校验能力。

    Attributes:
        model_cls: 开发者声明的 `pydantic.BaseModel` 子类。
        name: 规整后的 Schema 名称（仅含 `[a-zA-Z0-9_-]`，最长 64 字符）。
        raw_json_schema: 原始 Pydantic JSON Schema（已剥离顶层 `title`）。
        strict_json_schema: 经 `ensure_strict_json_schema` 规整后的严格 Schema；
            若模型含 `dict[str, Any]` 等无法严格化的结构则为 `None`，触发 Prompt 注入降级。
    """

    model_cls: type[BaseModel]
    name: str
    raw_json_schema: dict[str, Any]
    strict_json_schema: dict[str, Any] | None

    def to_openai_response_format(self) -> dict[str, Any] | None:
        """构建 OpenAI Chat Completions `response_format` 参数。

        Returns:
            包含 `strict: True` 与深拷贝 Schema 的字典；若无法严格化则返回 `None`。
        """
        if self.strict_json_schema is None:
            return None
        return {
            "type": "json_schema",
            "json_schema": {
                "name": self.name,
                "strict": True,
                "schema": copy.deepcopy(self.strict_json_schema),
            },
        }

    def build_prompt_instruction(self) -> str:
        """生成追加到动态 `system` 提示词尾部的确定性 JSON Schema 约束说明。

        序列化时启用 `sort_keys=True` 与紧凑分隔符，确保同一 Agent 多轮请求的
        system 前缀字节级一致以最大化 Prompt Cache 命中率；文案显式区分最终回复与工具调用，
        避免携带工具的 Agent 误放弃工具调用。

        Returns:
            确定性结构化输出指令文本。
        """
        schema_source = (
            self.strict_json_schema
            if self.strict_json_schema is not None
            else self.raw_json_schema
        )
        schema_json = json.dumps(
            schema_source,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return (
            "Structured Output Requirement:\n"
            "When producing your final response (and not calling any tools), "
            f"you MUST output a single valid JSON object strictly matching the '{self.name}' JSON Schema below. "
            "Do not include any extra explanation, surrounding prose, or Markdown code fences.\n"
            f"JSON Schema: {schema_json}"
        )

    def build_retry_feedback(self, error_detail: str) -> str:
        """构造结构化输出校验失败后的 `user` 角色自愈纠偏消息。

        Args:
            error_detail: 来自 `OutputValidationError` 的精简校验错误摘要。

        Returns:
            引导模型修正格式并重新输出合法 JSON 的反馈文本。
        """
        return (
            f"Your previous response did not match the required '{self.name}' JSON schema.\n"
            f"{error_detail}\n"
            "Please fix the issues and reply with ONLY a single valid JSON object matching the schema, "
            "without extra commentary or Markdown code fences."
        )

    def validate_text(self, raw_text: str) -> Any:
        """提取 JSON、按 `model_cls` 校验并返回可直接 JSON 序列化的结构。

        通过 `model_dump(mode="json")` 将 `datetime`、`UUID`、`Decimal`、`Enum` 与嵌套
        `BaseModel` 统一转换为原生 JSON 兼容类型，确保写入 `RunSnapshot.final_output_parsed`
        后可被下游 SQLite / JSON 持久化无损落盘。

        Args:
            raw_text: 模型本轮返回的原始文本。

        Returns:
            经 `model_dump(mode="json")` 转换后的 JSON 兼容 Python 对象。

        Raises:
            OutputValidationError: 输出为空、JSON 语法错误或不符合 Pydantic 模型约束时抛出。
        """
        candidate = extract_json_payload(raw_text)
        if not candidate:
            raise OutputValidationError(
                f"Empty model output; expected valid JSON matching '{self.name}'."
            )
        try:
            validated = self.model_cls.model_validate_json(candidate)
        except ValidationError as exc:
            raise OutputValidationError(_format_validation_error(self.name, exc)) from exc
        return validated.model_dump(mode="json")


def build_output_schema(output_type: type[Any]) -> OutputSchema:
    """将 `pydantic.BaseModel` 子类编译为不可变 `OutputSchema`。

    Args:
        output_type: `Agent.output_type` 配置项，必须是 `pydantic.BaseModel` 子类。

    Returns:
        编译完成的 `OutputSchema` 实例；无法严格化时 `strict_json_schema` 自动降级为 `None`。

    Raises:
        UserError: `output_type` 不是 `pydantic.BaseModel` 子类时立即 Fail-Fast 报错。
    """
    if not (isinstance(output_type, type) and issubclass(output_type, BaseModel)):
        raise UserError(
            f"Agent.output_type must be a pydantic.BaseModel subclass, got {output_type!r}."
        )

    raw_schema = output_type.model_json_schema()
    raw_schema.pop("title", None)

    # 开放字典（如 dict[str, Any]）在 OpenAI 严格模式下会触发 UserError，捕获后降级为 Prompt 注入
    try:
        strict_schema: dict[str, Any] | None = ensure_strict_json_schema(raw_schema)
    except UserError:
        strict_schema = None

    return OutputSchema(
        model_cls=output_type,
        name=_normalize_schema_name(output_type),
        raw_json_schema=raw_schema,
        strict_json_schema=strict_schema,
    )
