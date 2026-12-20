"""核心运行时异常体系（按开发者错误、模型行为错误与运行控制边界分层）。"""

from __future__ import annotations


class AgentRuntimeError(Exception):
    """Agent Runtime 全部受控异常的统一基类。"""


class UserError(AgentRuntimeError):
    """开发者配置错误（如工具签名非法、重名冲突或配置缺失）。"""


class ModelBehaviorError(AgentRuntimeError):
    """模型输出行为异常（如工具参数 JSON 损坏或 Pydantic 校验不通过）。"""


class OutputValidationError(ModelBehaviorError):
    """模型最终输出在耗尽自愈重试后仍未通过 Agent.output_type 结构化校验。"""


class MaxTurnsExceeded(AgentRuntimeError):
    """单次运行超过 RunConfig.max_turns 上限仍未得到最终输出。"""


class MaxHandoffsExceeded(AgentRuntimeError):
    """单次运行交接次数超过 RunConfig.max_handoffs 上限。"""


class MaxSubagentDepthExceeded(AgentRuntimeError):
    """子 Agent 嵌套调用深度超过 RunConfig.max_subagent_depth 上限。"""


class GuardrailTripwireTriggered(AgentRuntimeError):
    """输入、工具或输出护栏触发熔断异常。"""

    def __init__(self, guardrail_name: str, stage: str, reason: str = "") -> None:
        self.guardrail_name = guardrail_name
        self.stage = stage
        self.reason = reason
        super().__init__(f"Guardrail '{guardrail_name}' tripped at {stage}: {reason}")


class TokenBudgetExceeded(AgentRuntimeError):
    """累计消耗 Token 超过 RunConfig.max_total_tokens 预算上限。"""


class DoomLoopDetected(AgentRuntimeError):
    """检测到连续重复工具调用或连续工具报错死循环。"""


class ToolTimeoutError(AgentRuntimeError):
    """单次工具执行超过 RunConfig.tool_timeout_sec 超时阈值。"""
