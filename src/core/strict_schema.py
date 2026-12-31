"""OpenAI 严格模式 JSON Schema 规整器（供 `@function_tool`、`Handoff` 与 `OutputSchema` 共用）。

核心规则与设计不变量：
  1. 深拷贝输入 Schema，绝不就地污染调用方对象。
  2. 为所有 `object` 节点补齐 `additionalProperties: false` 与全量 `required` 键列表；
     若显式出现 `additionalProperties: true`（如开放字典 `dict[str, Any]`），立即抛出 `UserError`。
  3. 兼容 OpenAI strict 限制：将 `oneOf` 合并为 `anyOf`、展平单元素 `allOf`、移除 `default: None`，
     并对携带兄弟字段（如 `description`）的本地 `$ref` 执行内联展开。
"""

from __future__ import annotations

import copy
from typing import Any, TypeGuard

from src.core.exceptions import UserError

# 空参数/空对象时的默认严格 Schema 模板
_EMPTY_SCHEMA: dict[str, Any] = {
    "additionalProperties": False,
    "type": "object",
    "properties": {},
    "required": [],
}


def _is_dict(obj: object) -> TypeGuard[dict[str, Any]]:
    return isinstance(obj, dict)


def _is_list(obj: object) -> TypeGuard[list[Any]]:
    return isinstance(obj, list)


def _resolve_ref(*, root: dict[str, Any], ref: str) -> Any:
    """在根 Schema 内解析 `#/` 开头的本地 JSON Pointer `$ref` 引用。

    Args:
        root: 顶层根 JSON Schema 字典。
        ref: 待解析的 `$ref` 引用路径（必须以 `#/` 开头）。

    Returns:
        引用指向的目标 Schema 节点。

    Raises:
        UserError: 引用非本地路径或路径段无法命中时抛出。
    """
    if not ref.startswith("#/"):
        raise UserError(f"Unsupported non-local JSON schema $ref: {ref!r}")
    target: Any = root
    for part in ref[2:].split("/"):
        if not isinstance(target, dict) or part not in target:
            raise UserError(f"Could not resolve JSON schema $ref {ref!r} at segment {part!r}")
        target = target[part]
    return target


def ensure_strict_json_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """返回符合 OpenAI strict 模式约束的深拷贝 JSON Schema。

    Args:
        schema: Pydantic 或手动构造的原始 JSON Schema 字典。

    Returns:
        已完成递归规整的严格 JSON Schema 副本（输入为空字典时返回空对象严格模板）。

    Raises:
        UserError: Schema 含有 `additionalProperties=True` 或无法解析的 `$ref` 时抛出。
    """
    if not schema:
        return copy.deepcopy(_EMPTY_SCHEMA)
    copied = copy.deepcopy(schema)
    return _ensure_strict(copied, path=(), root=copied)


def _ensure_strict(
    json_schema: object,
    *,
    path: tuple[str, ...],
    root: dict[str, Any],
    resolving_refs: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """递归就地规整已深拷贝的 Schema 子树，覆盖 `$defs`、`properties`、`items` 与组合关键字。"""
    if not _is_dict(json_schema):
        raise TypeError(f"Expected dict schema at path={path}, got {type(json_schema).__name__}")

    for defs_key in ("$defs", "definitions"):
        defs = json_schema.get(defs_key)
        if _is_dict(defs):
            for def_name, def_schema in defs.items():
                _ensure_strict(
                    def_schema,
                    path=(*path, defs_key, def_name),
                    root=root,
                    resolving_refs=resolving_refs | {f"#/{defs_key}/{def_name}"},
                )

    typ = json_schema.get("type")
    if typ == "object" and "additionalProperties" not in json_schema:
        json_schema["additionalProperties"] = False
    elif typ == "object" and json_schema.get("additionalProperties") is True:
        raise UserError(
            f"additionalProperties=True is not allowed in strict schema (path={path}). "
            "Set strict_json_schema=False if open-ended dicts are required."
        )

    properties = json_schema.get("properties")
    if _is_dict(properties):
        json_schema["required"] = list(properties.keys())
        json_schema["properties"] = {
            key: _ensure_strict(
                prop_schema,
                path=(*path, "properties", key),
                root=root,
                resolving_refs=resolving_refs,
            )
            for key, prop_schema in properties.items()
        }

    items = json_schema.get("items")
    if _is_dict(items):
        json_schema["items"] = _ensure_strict(
            items, path=(*path, "items"), root=root, resolving_refs=resolving_refs
        )

    any_of = json_schema.get("anyOf")
    if _is_list(any_of):
        json_schema["anyOf"] = [
            _ensure_strict(
                variant,
                path=(*path, "anyOf", str(i)),
                root=root,
                resolving_refs=resolving_refs,
            )
            for i, variant in enumerate(any_of)
        ]

    # OpenAI strict 模式禁止嵌套 oneOf，统一并入等价的 anyOf
    one_of = json_schema.get("oneOf")
    if _is_list(one_of):
        existing_any_of = json_schema.get("anyOf")
        merged: list[Any] = list(existing_any_of) if _is_list(existing_any_of) else []
        merged.extend(
            _ensure_strict(
                variant,
                path=(*path, "oneOf", str(i)),
                root=root,
                resolving_refs=resolving_refs,
            )
            for i, variant in enumerate(one_of)
        )
        json_schema["anyOf"] = merged
        json_schema.pop("oneOf")

    # 仅含单个分支的 allOf 直接向上展平，减少嵌套引用层级
    all_of = json_schema.get("allOf")
    if _is_list(all_of):
        if len(all_of) == 1:
            json_schema.update(
                _ensure_strict(
                    all_of[0],
                    path=(*path, "allOf", "0"),
                    root=root,
                    resolving_refs=resolving_refs,
                )
            )
            json_schema.pop("allOf")
        else:
            json_schema["allOf"] = [
                _ensure_strict(
                    entry,
                    path=(*path, "allOf", str(i)),
                    root=root,
                    resolving_refs=resolving_refs,
                )
                for i, entry in enumerate(all_of)
            ]

    if "default" in json_schema and json_schema["default"] is None:
        json_schema.pop("default")

    # OpenAI strict 模式拒绝与 $ref 并存的兄弟关键字（如 description），需内联目标定义后重新规整
    ref = json_schema.get("$ref")
    if isinstance(ref, str) and len(json_schema) > 1:
        if ref in resolving_refs:
            raise UserError(f"Cyclic JSON schema $ref detected: {ref!r} (path={path}).")
        resolved = _resolve_ref(root=root, ref=ref)
        if not _is_dict(resolved):
            raise UserError(f"Resolved $ref {ref!r} is not an object schema")
        json_schema.pop("$ref")
        merged_schema = {**copy.deepcopy(resolved), **json_schema}
        return _ensure_strict(
            merged_schema,
            path=path,
            root=root,
            resolving_refs=resolving_refs | {ref},
        )

    return json_schema
