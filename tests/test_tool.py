"""Offline unit tests for strict_schema and @function_tool."""

from __future__ import annotations

from typing import Annotated

import pytest
from pydantic import BaseModel, Field

from src.core.exceptions import ModelBehaviorError, UserError
from src.core.strict_schema import ensure_strict_json_schema
from src.core.tool import function_tool, to_openai_tool_schema
from src.core.types import Agent, RunConfig, RunSnapshot, TurnContext


def _dummy_ctx(user_context: object = None) -> TurnContext:
    agent = Agent(name="Tester", instructions="test", model="gpt-6.2-sol")
    snap = RunSnapshot(run_id="r1", root_agent="Tester", active_agent="Tester", messages=[])
    return TurnContext(snapshot=snap, agent=agent, config=RunConfig(), user_context=user_context)


def test_ensure_strict_json_schema_normalizes_objects_refs_and_oneof() -> None:
    raw = {
        "type": "object",
        "$defs": {
            "Item": {
                "type": "object",
                "properties": {"id": {"type": "integer"}},
            }
        },
        "properties": {
            "item": {"$ref": "#/$defs/Item", "description": "Primary item"},
            "choice": {"oneOf": [{"type": "string"}, {"type": "integer"}]},
            "note": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None},
        },
    }
    strict = ensure_strict_json_schema(raw)
    assert strict["additionalProperties"] is False
    assert set(strict["required"]) == {"item", "choice", "note"}
    # $ref with sibling description must be inlined cleanly.
    assert "$ref" not in strict["properties"]["item"]
    assert strict["properties"]["item"]["description"] == "Primary item"
    assert strict["properties"]["item"]["additionalProperties"] is False
    # oneOf must be normalized to anyOf.
    assert "oneOf" not in strict["properties"]["choice"]
    assert len(strict["properties"]["choice"]["anyOf"]) == 2
    # default: None must be stripped.
    assert "default" not in strict["properties"]["note"]
    # Input dict must not be mutated.
    assert "additionalProperties" not in raw


def test_ensure_strict_json_schema_rejects_additional_properties_true() -> None:
    with pytest.raises(UserError):
        ensure_strict_json_schema({"type": "object", "additionalProperties": True, "properties": {}})


async def test_function_tool_sync_google_docstring_and_validation() -> None:
    @function_tool
    def calc_sum(a: int, b: int, note: str | None = None) -> dict[str, object]:
        """Compute the sum of two integers.

        Args:
            a: First addend.
            b: Second addend.
            note: Optional label attached to the output.
        """
        return {"sum": a + b, "note": note}

    assert calc_sum.name == "calc_sum"
    assert calc_sum.description == "Compute the sum of two integers."
    assert calc_sum.risk == "read_only"
    assert calc_sum.idempotency == "idempotent"
    assert calc_sum.parameters["additionalProperties"] is False
    assert set(calc_sum.parameters["required"]) == {"a", "b", "note"}
    assert calc_sum.parameters["properties"]["a"]["description"] == "First addend."

    openai_def = to_openai_tool_schema(calc_sum, include_strict=True)
    assert openai_def["type"] == "function"
    assert openai_def["function"]["strict"] is True

    out = await calc_sum.handler({"a": 2, "b": 40, "note": "ok"}, _dummy_ctx())
    assert out == '{"sum": 42, "note": "ok"}'

    with pytest.raises(ModelBehaviorError):
        await calc_sum.handler({"a": "not-an-int", "b": 1, "note": None}, _dummy_ctx())


async def test_function_tool_hides_turn_context_and_supports_pydantic_models() -> None:
    class Query(BaseModel):
        keyword: str
        limit: Annotated[int, Field(description="Max items")] = 5

    @function_tool(name="search_docs", risk="read_only", idempotency="idempotent")
    async def _search(ctx: TurnContext, query: Query) -> str:
        """Search workspace docs."""
        tenant = str(ctx.user_context)
        return f"{tenant}:{query.keyword}:{query.limit}"

    # Leading TurnContext parameter must NOT appear in LLM schema.
    assert "ctx" not in _search.parameters["properties"]
    assert "query" in _search.parameters["properties"]

    res = await _search.handler({"query": {"keyword": "wal", "limit": 3}}, _dummy_ctx(user_context="acme"))
    assert res == "acme:wal:3"


def test_function_tool_rejects_varargs() -> None:
    with pytest.raises(UserError):

        @function_tool
        def bad_tool(*args: str) -> str:
            return ",".join(args)
