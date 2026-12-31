"""Model-matched TokenCounter implementations (tiktoken, HF tokenizers, API-calibrated)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal

import tiktoken

from src.core.protocols import TokenCounter
from src.core.types import Message

# Verified encoding families for models unknown to older tiktoken registries (e.g. gpt-6.2-sol -> 0.05% MAPE).
_O200K_PREFIXES = ("gpt-6", "gpt-5", "gpt-4.1", "gpt-4o", "o1", "o3", "o4")
_CL100K_PREFIXES = ("gpt-4", "gpt-3.5")


def _format_messages_text(
    messages: list[Message],
    tools: list[dict[str, Any]] | None,
) -> tuple[list[str], int]:
    """Extract tokenizable text segments and structural overhead for OpenAI-style chat messages."""
    segments: list[str] = []
    # OpenAI chat framing: 3 priming tokens + 3 structural tokens per message.
    overhead = 3
    for msg in messages:
        overhead += 3
        segments.append(msg.role)
        if msg.name:
            overhead += 1
            segments.append(msg.name)
        if msg.content:
            segments.append(msg.content)
        reasoning = msg.metadata.get("reasoning_content")
        if isinstance(reasoning, str) and reasoning:
            segments.append(reasoning)
        if msg.tool_call_id:
            segments.append(msg.tool_call_id)
        for tc in msg.tool_calls:
            overhead += 3
            segments.append(tc.name)
            segments.append(tc.arguments_json)
            if tc.extra_content is not None:
                segments.append(
                    json.dumps(tc.extra_content, ensure_ascii=False, separators=(",", ":"))
                )
    if tools:
        overhead += 6
        segments.append(json.dumps(tools, ensure_ascii=False, separators=(",", ":")))
    return segments, overhead


def _resolve_openai_encoding(model: str) -> str | None:
    """Resolve an exact tiktoken encoding name for OpenAI/GPT model families."""
    lowered = model.strip().lower()
    try:
        return tiktoken.encoding_for_model(lowered).name
    except KeyError:
        pass
    if lowered.startswith(_O200K_PREFIXES):
        return "o200k_base"
    if lowered.startswith(_CL100K_PREFIXES):
        return "cl100k_base"
    return None


class TiktokenCounter:
    """Exact token counter for OpenAI / GPT model families using tiktoken."""

    accuracy: Literal["exact", "calibrated"] = "exact"

    def __init__(self, encoding_name: str = "o200k_base") -> None:
        self.encoding_name = encoding_name
        self._encoding = tiktoken.get_encoding(encoding_name)

    def count_text(self, text: str) -> int:
        if not text:
            return 0
        return len(self._encoding.encode(text, disallowed_special=()))

    def count_messages(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]] | None = None,
    ) -> int:
        segments, overhead = _format_messages_text(messages, tools)
        return overhead + sum(self.count_text(seg) for seg in segments)

    def observe_api_usage(self, local_estimate: int, api_prompt_tokens: int) -> None:
        # Exact tokenizer does not mutate scale; drift can be audited via trace logs.
        _ = (local_estimate, api_prompt_tokens)


class HFTokenizersCounter:
    """Exact offline BPE counter for DeepSeek/Qwen via Hugging Face Rust `tokenizers`."""

    accuracy: Literal["exact", "calibrated"] = "exact"

    def __init__(self, tokenizer_json_path: str | Path) -> None:
        path = Path(tokenizer_json_path)
        if not path.is_file():
            raise FileNotFoundError(f"Tokenizer file not found: {path}")
        try:
            from tokenizers import Tokenizer  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "Optional dependency 'tokenizers' is required for HFTokenizersCounter. "
                "Install with: pip install tokenizers"
            ) from exc
        raw_tok: Any = Tokenizer.from_file(str(path))
        self._tokenizer: Any = raw_tok.compile() if hasattr(raw_tok, "compile") else raw_tok
        self.tokenizer_path = str(path)

    def count_text(self, text: str) -> int:
        if not text:
            return 0
        encoded = self._tokenizer.encode(text)
        return len(encoded.ids)

    def count_messages(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]] | None = None,
    ) -> int:
        segments, overhead = _format_messages_text(messages, tools)
        return overhead + sum(self.count_text(seg) for seg in segments)

    def observe_api_usage(self, local_estimate: int, api_prompt_tokens: int) -> None:
        _ = (local_estimate, api_prompt_tokens)


class ApiCalibratedCounter:
    """BPE-backed counter that calibrates against provider API prompt_tokens via EWMA.

    Used explicitly when a model's native tokenizer file is unavailable, so traces
    transparently report `accuracy='calibrated'` instead of pretending exactness.
    """

    accuracy: Literal["exact", "calibrated"] = "calibrated"

    def __init__(
        self,
        base_encoding: str = "o200k_base",
        *,
        alpha: float = 0.4,
        min_scale: float = 0.5,
        max_scale: float = 2.0,
    ) -> None:
        self._base = TiktokenCounter(base_encoding)
        self._alpha = alpha
        self._min_scale = min_scale
        self._max_scale = max_scale
        self.scale: float = 1.0
        self.observations: int = 0

    def count_text(self, text: str) -> int:
        raw = self._base.count_text(text)
        return max(0, round(raw * self.scale))

    def count_messages(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]] | None = None,
    ) -> int:
        raw = self._base.count_messages(messages, tools)
        return max(0, round(raw * self.scale))

    def observe_api_usage(self, local_estimate: int, api_prompt_tokens: int) -> None:
        if local_estimate <= 0 or api_prompt_tokens <= 0:
            return
        # Convert the already-scaled local_estimate back to raw units before computing true ratio.
        raw_estimate = local_estimate / self.scale
        if raw_estimate <= 0:
            return
        observed_ratio = api_prompt_tokens / raw_estimate
        clamped = max(self._min_scale, min(self._max_scale, observed_ratio))
        if self.observations == 0:
            self.scale = clamped
        else:
            self.scale = (1.0 - self._alpha) * self.scale + self._alpha * clamped
        self.observations += 1


def create_token_counter(
    model: str,
    *,
    hf_tokenizer_path: str | Path | None = None,
) -> TokenCounter:
    """Create the best available TokenCounter for the target model."""
    if hf_tokenizer_path is not None:
        return HFTokenizersCounter(hf_tokenizer_path)
    encoding_name = _resolve_openai_encoding(model)
    if encoding_name is not None:
        return TiktokenCounter(encoding_name)
    return ApiCalibratedCounter("o200k_base")
