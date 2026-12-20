# Step 2 规格书：四层 Guardrails、Middleware 管线、独立重试装饰器与统一 HITL 挂起恢复

- **状态**：待开发实现（基于已生效的 [ADR-001](../adr/ADR-001-contract-extensions.md) 与已完成交付的 [Step 1 规格书](./step1_spec.md)）
- **日期**：2026-12-19
- **适用范围**：
  - `src/providers/retrying.py`（新增）、`src/providers/openai_compat.py`（向后兼容微调）、`src/providers/__init__.py`
  - `src/core/guardrails.py`（新增）、`src/core/hooks.py`（新增）、`src/core/runner.py`（扩展）、`src/core/__init__.py`
  - `examples/02_guardrails_and_middleware.py`（新增）及离线单测

---

## 1. 核心目标与非目标

### 1.1 核心目标
1. **传输层独立重试装饰器（`RetryingModelProvider`）**：以装饰器模式包裹任意 `ModelProvider`，对可重试 HTTP 状态码与网络/超时异常执行指数退避 + jitter 与 `Retry-After` 解析，严格遵守“已产出半截流内容绝不重试、绝不吞 `asyncio.CancelledError`”两条安全红线。
2. **四层 Guardrails 与分级工具风控（`src/core/guardrails.py`）**：提供输入、工具输入、工具输出、最终输出四层轻量装饰器与函数包装器，以及内置高危 Shell 黑名单、只读挂载路径写保护与风险分级审批的 `RiskTieredToolGuardrail`。
3. **Middleware 管线与内置韧性治理（`src/core/hooks.py`）**：提供正序入、逆序出的洋葱模型 `MiddlewareChain`，内置 `TokenBudgetMiddleware` 与按 `run_id` 严格隔离且结束自动清理防泄漏的 `DoomLoopMiddleware`。
4. **Runner 生产级集成与统一 `paused -> resume` HITL 机制（`src/core/runner.py`）**：
   - 接入 `blocking` / `parallel` 输入护栏（独立 `guardrail_cancel_event` 与外部 `cancel_event` 隔离，命中准确置 `"tripped"` 不写残缺历史）；
   - 加固工具调度（`before_tool` → `tool_guardrails` → `read_only` 并发 / 非只读串行且按原序回写 → `tool_timeout_sec` 超时保护 → `tool_output_guardrails` 脱敏/阻断 → `after_tool`）；
   - 接入最终输出护栏（置于 `output_type` 校验之后，命中即清除 `final_output_parsed` 与违规回复）；
   - 提供统一内存恢复入口 `resume_from_snapshot` / `resume_streamed_from_snapshot`，同时支持 `paused` 人工审批结清（含按 `handoffs` 图反查 `active_agent`）与 `completed` 正常多轮续聊（Thread Continuation）。

### 1.2 非目标（严控复杂度）
- **不修改 ADR-001 冻结的核心契约文件**：`src/core/types.py`、`src/core/protocols.py`、`src/core/exceptions.py`、`src/core/trace.py` 均已就位，Step 2 **禁止改动**上述 4 个文件。
- **不引入持久化 WAL / SQLite 崩溃恢复**：Step 2 仅落地内存态 `RunSnapshot` 的 `paused -> resume` 与 `completed` 续聊；SQLite 双检查点持久化与 `UNCERTAIN` 崩溃恢复留待 Step 6 复用同一 `PendingApproval` / `ApprovalResolution` 契约实现。
- **不将重试逻辑耦合进 `Middleware`**：HTTP/网络重试职责严格归属 `RetryingModelProvider`，避免与流式消费、`Middleware` 钩子顺序产生状态耦合。
- **不引入 LLM 分类器内置实现或外部安全 SDK 依赖**：四层护栏函数包装器天然支持业务方注入同步/异步自定义规则或小模型调用，框架层零新增第三方依赖。

---

## 2. 模块清单与改动边界

| 文件路径 | 变更类型 | 变更内容 |
| :--- | :--- | :--- |
| `src/providers/openai_compat.py` | **微调** | `ProviderHTTPError` 增加向后兼容可选参数 `retry_after` / `headers`，非 200 时透传响应头 `Retry-After` |
| `src/providers/retrying.py` | **新增** | `DEFAULT_RETRYABLE_STATUS_CODES`、`parse_retry_after`、`RetryingModelProvider` |
| `src/providers/__init__.py` | **修改** | 导出 `RetryingModelProvider`、`DEFAULT_RETRYABLE_STATUS_CODES`、`parse_retry_after` |
| `src/core/guardrails.py` | **新增** | 四层包装器与装饰器、`DEFAULT_DANGEROUS_SHELL_PATTERNS`、`RiskTieredToolGuardrail` |
| `src/core/hooks.py` | **新增** | `BaseMiddleware`、`MiddlewareChain`、`TokenBudgetMiddleware`、`DoomLoopMiddleware` |
| `src/core/runner.py` | **修改** | 集成四层护栏、Middleware 管线、分级并发/串行工具调度、超时保护、独立 `guardrail_cancel_event`、`resume_from_snapshot` / `resume_streamed_from_snapshot` |
| `src/core/__init__.py` | **修改** | 导出 `guardrails.py` 与 `hooks.py` 公开符号 |
| `examples/02_guardrails_and_middleware.py` | **新增** | 四层 Guardrails、HITL `paused -> resume`、Middleware 与 `RetryingModelProvider` 端到端演示 |
| `tests/` | **新增测试** | 离线单元测试，完整覆盖 AC1–AC7（使用 `ScriptedProvider` 与 `httpx.MockTransport`） |

> 全部新增与修改代码须遵循 `from __future__ import annotations`，满足 `mypy src`（strict）与 `ruff check src tests`，并沿用 Step 1 的高信噪比中文注释规范（仅注释模块职责、关键不变量与复杂并发/状态边界，禁止注水）。

---

## 3. 精确模块设计与类型契约

### 3.1 `src/providers/openai_compat.py`（向后兼容微调）

扩展 `ProviderHTTPError` 以保留 `Retry-After` 与原始响应头（原有 `ProviderHTTPError(status_code, body)` 调用 100% 兼容）：

```python
class ProviderHTTPError(RuntimeError):
    """上游模型 API 返回非 200 HTTP 状态码时抛出的显式错误。"""

    def __init__(
        self,
        status_code: int,
        body: str,
        *,
        retry_after: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(f"Provider HTTP {status_code}: {body[:400]}")
        self.status_code = status_code
        self.body = body
        self.headers: dict[str, str] = dict(headers) if headers is not None else {}
        # 若未显式传入 retry_after，则从 headers 大小写不敏感提取
        self.retry_after: str | None = (
            retry_after
            if retry_after is not None
            else next(
                (v for k, v in self.headers.items() if k.lower() == "retry-after"),
                None,
            )
        )
```

`OpenAICompatibleProvider.stream` 在 `resp.status_code != 200` 分支透传：
```python
raise ProviderHTTPError(
    resp.status_code,
    raw_err.decode("utf-8", errors="replace"),
    retry_after=resp.headers.get("retry-after"),
    headers=dict(resp.headers),
)
```

---

### 3.2 新增模块：`src/providers/retrying.py`

#### 3.2.1 常量与辅助函数

```python
DEFAULT_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({408, 429, 500, 502, 503, 504})


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """解析 HTTP `Retry-After` 头（支持非负数字秒数与 RFC 9110 HTTP-date），非法值返回 None。"""
```

**`parse_retry_after` 规则**：
1. `value` 为 `None` 或去空白后为空串 -> 返回 `None`。
2. 尝试 `float(stripped)`：若成功且非 NaN/Inf，返回 `max(0.0, parsed)`。
3. 否则调用 `email.utils.parsedate_to_datetime(stripped)`：
   - 若解析出的 `datetime` 无时区信息（`dt.tzinfo is None`），按 `datetime.UTC` 处理；
   - 计算 `dt.timestamp() - (now if now is not None else time.time())`，夹紧为 `max(0.0, delta)`（已过期时间戳返回 `0.0`）。
4. 解析失败（`TypeError` / `ValueError`）-> 返回 `None`（交由指数退避兜底）。

#### 3.2.2 `RetryingModelProvider`

```python
RetryCallback = Callable[[int, BaseException, float], None]


class RetryingModelProvider:
    """ModelProvider 独立传输重试装饰器（支持指数退避 + jitter、Retry-After 与半截流保护）。"""

    def __init__(
        self,
        inner: ModelProvider,
        *,
        max_retries: int = 3,
        base_delay_sec: float = 0.5,
        max_delay_sec: float = 30.0,
        jitter_ratio: float = 0.25,
        retryable_status_codes: frozenset[int] = DEFAULT_RETRYABLE_STATUS_CODES,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: Callable[[], float] = random.random,
        on_retry: RetryCallback | None = None,
    ) -> None: ...

    async def aclose(self) -> None:
        """若被装饰 Provider 提供 `aclose()`，则向上代理关闭连接池。"""

    async def __aenter__(self) -> RetryingModelProvider: ...
    async def __aexit__(self, *_: object) -> None: ...

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]: ...
```

**关键实现与安全不变量**：
1. **构造校验**：`max_retries < 0`、`base_delay_sec < 0`、`max_delay_sec < 0` 或 `not (0.0 <= jitter_ratio <= 1.0)` 时立即抛出 `ValueError`。
2. **可重试错误判定**：
   - `asyncio.CancelledError` -> **永不重试、绝不吞掉**，直接传播；
   - `ProviderHTTPError` 且 `exc.status_code in self._retryable_status_codes` -> 可重试；
   - `httpx.TimeoutException` 或 `httpx.NetworkError` -> 可重试；
   - 其他异常（含 400/401/403/404/422、JSON 解析异常等）-> 不可重试，立即抛出。
3. **半截流安全边界（严禁重复吐出内容）**：
   - 在单次 `stream()` 调用内维护局部变量 `emitted_payload: bool = False`。
   - 一旦内部流产出任意 `chunk.kind in ("text_delta", "tool_call_delta")`：立即置 `emitted_payload = True` 并 `yield chunk`。
   - 若在 `emitted_payload is True` 之后捕获任何错误（即使是 `httpx.NetworkError` / `TimeoutException`），**严禁重试**，直接向外重新抛出。
   - 仅当 `emitted_payload is False` 且 `attempt < self._max_retries` 且属于可重试错误时，才进入退避重试（总尝试次数上限为 `max_retries + 1`）。
4. **底层流可靠回收**：
   - 每次尝试消费 `inner_stream` 时在 `finally` 中检查 `aclose = getattr(inner_stream, "aclose", None)` 并按需 `await aclose()`，确保中断、异常或取消时底层 HTTP 流立即关闭。
5. **退避与 `Retry-After` 计算**：
   - `attempt` 从 `0` 开始（首次失败后 `attempt == 0`，对应第 `1` 次重试）：
   - 指数基值：`exp_delay = min(self._max_delay_sec, self._base_delay_sec * (2 ** attempt))`。
   - 抖动值：`jitter = exp_delay * self._jitter_ratio * (2.0 * self._rng() - 1.0)`；`delay = min(self._max_delay_sec, max(0.0, exp_delay + jitter))`（`jitter_ratio == 0.0` 时严格等于 `exp_delay`）。
   - `Retry-After` 覆盖：若异常为 `ProviderHTTPError` 且 `parse_retry_after(exc.retry_after)` 返回非 `None` 的 `ra_sec`，则优先采用 `delay = min(self._max_delay_sec, max(0.0, ra_sec))`（受 `max_delay_sec` 夹紧防止服务端返回极端长等待挂死协程）。
   - 若提供 `on_retry`，睡眠前调用 `on_retry(attempt + 1, exc, delay)`，随后 `await self._sleep_fn(delay)`。

---

### 3.3 新增模块：`src/core/guardrails.py`

全部护栏类严格满足 `src/core/protocols.py` 中冻结的 4 个 Protocol，且同步/异步检查函数均由包装器统一适配并自动计量 `latency_ms`（若回调返回的 `decision.latency_ms == 0.0` 则回填实测毫秒数）。

#### 3.3.1 四层函数包装器与装饰器

```python
InputGuardrailFn = Callable[[str, RunSnapshot], GuardrailDecision | Awaitable[GuardrailDecision]]
OutputGuardrailFn = Callable[[str, RunSnapshot], GuardrailDecision | Awaitable[GuardrailDecision]]
ToolGuardrailFn = Callable[
    [ToolCall, ToolSpec, RunSnapshot],
    GuardrailDecision | Awaitable[GuardrailDecision],
]
ToolOutputGuardrailFn = Callable[
    [ToolCall, ToolSpec, str, RunSnapshot],
    GuardrailDecision | Awaitable[GuardrailDecision],
]


@dataclass(frozen=True)
class FunctionInputGuardrail:
    """将同步/异步校验函数包装为满足 InputGuardrail 协议的实例。"""

    func: InputGuardrailFn
    name: str
    mode: GuardrailMode = "parallel"

    async def check(self, text: str, snapshot: RunSnapshot) -> GuardrailDecision: ...


@dataclass(frozen=True)
class FunctionOutputGuardrail:
    """将同步/异步校验函数包装为满足 OutputGuardrail 协议的实例。"""

    func: OutputGuardrailFn
    name: str

    async def check(self, output: str, snapshot: RunSnapshot) -> GuardrailDecision: ...


@dataclass(frozen=True)
class FunctionToolGuardrail:
    """将同步/异步校验函数包装为满足 ToolGuardrail 协议的实例。"""

    func: ToolGuardrailFn
    name: str

    async def check(
        self, call: ToolCall, spec: ToolSpec, snapshot: RunSnapshot
    ) -> GuardrailDecision: ...


@dataclass(frozen=True)
class FunctionToolOutputGuardrail:
    """将同步/异步校验函数包装为满足 ToolOutputGuardrail 协议的实例。"""

    func: ToolOutputGuardrailFn
    name: str

    async def check(
        self, call: ToolCall, spec: ToolSpec, output: str, snapshot: RunSnapshot
    ) -> GuardrailDecision: ...
```

对应 4 个装饰器（均使用 `@overload` 同时支持无参 `@xxx` 与带参 `@xxx(...)` 写法，与 `@function_tool` 风格一致）：

```python
def input_guardrail(
    func: InputGuardrailFn | None = None,
    *,
    name: str | None = None,
    mode: GuardrailMode = "parallel",
) -> FunctionInputGuardrail | Callable[[InputGuardrailFn], FunctionInputGuardrail]: ...


def output_guardrail(
    func: OutputGuardrailFn | None = None,
    *,
    name: str | None = None,
) -> FunctionOutputGuardrail | Callable[[OutputGuardrailFn], FunctionOutputGuardrail]: ...


def tool_input_guardrail(
    func: ToolGuardrailFn | None = None,
    *,
    name: str | None = None,
) -> FunctionToolGuardrail | Callable[[ToolGuardrailFn], FunctionToolGuardrail]: ...


def tool_output_guardrail(
    func: ToolOutputGuardrailFn | None = None,
    *,
    name: str | None = None,
) -> FunctionToolOutputGuardrail | Callable[[ToolOutputGuardrailFn], FunctionToolOutputGuardrail]: ...
```

- 参数校验：`@input_guardrail` 中若 `mode not in ("parallel", "blocking")`，立即抛出 `UserError`。
- 护栏命名：`name` 为空时默认取 `getattr(func, "__name__", "unnamed_guardrail")`。
- **`ToolOutputGuardrail` 脱敏元数据约定**：
  - 当返回 `GuardrailDecision(tripwire=True, reason=..., metadata={"redacted_output": "..."})` 时，`Runner` 使用 `metadata["redacted_output"]` 替换工具输出（脱敏模式）；
  - 未提供字符串类型的 `redacted_output` 时，`Runner` 替换为阻断说明文案（阻断模式），防止敏感信息回流 LLM 上下文。

#### 3.3.2 `RiskTieredToolGuardrail`（分级工具风控）

```python
ApprovalDecision = Literal["approve", "reject", "pause"]
ApprovalHandler = Callable[
    [ToolCall, ToolSpec, RunSnapshot],
    ApprovalDecision | bool | Awaitable[ApprovalDecision | bool],
]

# 内置不可绕过的高危 Shell 命令正则黑名单：(rule_name, compiled_pattern)
DEFAULT_DANGEROUS_SHELL_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    # 1. 递归/强制删除根目录或根通配、--no-preserve-root（避免误伤 /sandbox/work/tmp）
    ("rm_root", re.compile(
        r"(?:^|[;&|]\s*)rm\s+(?:-[a-zA-Z]*\s+|--[a-z-]+\s+)*"
        r"(?:--no-preserve-root\b|/(?:\*|\s|$|[;&|]))"
    )),
    # 2. Fork bomb（经典 bash/sh 进程炸弹）
    ("fork_bomb", re.compile(r":\s*\(\s*\)\s*\{\s*:\s*\|\s*:\s*&\s*\}\s*;\s*:")),
    # 3. 磁盘格式化命令
    ("mkfs", re.compile(r"\bmkfs(?:\.[a-z0-9_+-]+)?\b", re.IGNORECASE)),
    # 4. 原始块设备/裸盘读写 dd if=
    ("dd_raw", re.compile(r"\bdd\s+if=", re.IGNORECASE)),
    # 5. 远程脚本管道直执行（curl/wget ... | sh/bash/zsh/dash/ksh）
    ("pipe_to_shell", re.compile(
        r"\b(?:curl|wget)\b[^|]*\|\s*(?:ba|z|da|k)?sh\b", re.IGNORECASE
    )),
    # 6. 根目录危险权限放开
    ("chmod_777_root", re.compile(
        r"\bchmod\s+(?:-[a-zA-Z]*R[a-zA-Z]*\s+)?777\s+/(?:\s|$|[;&|])"
    )),
    # 7. 关机/重启系统指令
    ("system_power", re.compile(r"\b(?:shutdown|reboot|halt|poweroff|init\s+[06])\b")),
)


class RiskTieredToolGuardrail:
    """基于 ToolSpec.risk 的分级工具护栏：硬黑名单 + 只读路径写保护 + 审批/挂起。"""

    def __init__(
        self,
        *,
        name: str = "risk_tiered_tool_guardrail",
        blocked_risks: frozenset[ToolRisk] | set[ToolRisk] = frozenset(),
        pause_on_risk: frozenset[ToolRisk] | set[ToolRisk] = frozenset({"destructive"}),
        readonly_paths: tuple[str, ...] = ("/sandbox/uploads",),
        extra_shell_patterns: tuple[tuple[str, re.Pattern[str]], ...] = (),
        approval_handler: ApprovalHandler | None = None,
    ) -> None: ...

    @property
    def name(self) -> str: ...

    async def check(
        self,
        call: ToolCall,
        spec: ToolSpec,
        snapshot: RunSnapshot,
    ) -> GuardrailDecision: ...
```

**`RiskTieredToolGuardrail.check` 精确评估顺序（不可绕过原则：硬安全红线优先于审批）**：
1. **高危 Shell 命令正则黑名单（硬阻断，不可被 `approval_handler` 放行）**：
   - 待检文本提取：当 `spec.risk in ("exec_sandbox", "destructive")` 时，递归提取 `call.arguments` 中全部字符串值；当 `spec.risk in ("read_only", "write_local")` 时，仅提取命令类键名（`{"cmd", "command", "shell", "script"}`）对应的字符串值。
   - 对每段文本依次匹配 `DEFAULT_DANGEROUS_SHELL_PATTERNS + extra_shell_patterns`。
   - 命中时返回：
     `GuardrailDecision(tripwire=True, reason=f"Blocked dangerous shell command matching '{rule_name}'.", latency_ms=..., metadata={"action": "block", "rule": rule_name, "risk": spec.risk})`。
2. **只读挂载路径写保护（默认 `readonly_paths = ("/sandbox/uploads",)`，硬阻断）**：
   - 路径规整函数 `_normalize_posix_path(raw: str) -> str`：将 `\` 转为 `/` 后经 `posixpath.normpath` 规整（消除 `/sandbox/uploads/../uploads/a.txt`、`//sandbox/uploads/a.txt` 等路径穿越与冗余斜杠）。
   - **场景 A（结构化写工具）**：当 `spec.risk in ("write_local", "destructive")` 时，递归扫描 `call.arguments` 中的全部字符串值，只要规整后等于某 `ro` 或以 `f"{ro}/"` 开头，立即硬阻断。
   - **场景 B（Shell 命令写入）**：当 `spec.risk in ("exec_sandbox", "destructive")` 时，若命令文本中包含指向某 `ro` 路径的写/删/改动作（匹配重定向 `>` / `>>`、`tee`、`rm`、`mv`、`cp`（目标位于 `ro`）、`touch`、`mkdir`、`rmdir`、`chmod`、`chown`、`truncate`、`sed -i`、`dd of=` 涉及规范化后的 `ro` 路径），立即硬阻断；**不得误拦只读读取命令**（如 `cat /sandbox/uploads/a.csv`、`ls /sandbox/uploads`、`head /sandbox/uploads/a.txt` 必须放行）。
   - 命中时返回：
     `GuardrailDecision(tripwire=True, reason=f"Write access to read-only path '{ro}' is prohibited.", latency_ms=..., metadata={"action": "block", "rule": "readonly_path_protection", "path": ro, "risk": spec.risk})`。
3. **黑名单风险等级拦截（`blocked_risks`）**：
   - 若 `spec.risk in self._blocked_risks`，返回硬阻断：
     `GuardrailDecision(tripwire=True, reason=f"Tool '{spec.name}' with risk='{spec.risk}' is blocked by policy.", latency_ms=..., metadata={"action": "block", "risk": spec.risk})`。
4. **审批/挂起风险等级拦截（`pause_on_risk`，默认 `{"destructive"}`）**：
   - 若 `spec.risk in self._pause_on_risk`：
     - 若配置了 `approval_handler`：调用 `raw = self._approval_handler(call, spec, snapshot)`（若为 awaitable 则 `await`）：
       - `raw is True` 或 `raw == "approve"` -> 放行：`GuardrailDecision(tripwire=False, latency_ms=..., metadata={"action": "approve", "risk": spec.risk})`；
       - `raw is False` 或 `raw == "reject"` -> 硬拒绝：`GuardrailDecision(tripwire=True, reason=f"Tool '{spec.name}' rejected by approval handler.", latency_ms=..., metadata={"action": "block", "risk": spec.risk})`；
       - `raw == "pause"` -> 触发统一挂起：`GuardrailDecision(tripwire=True, reason=f"Tool '{spec.name}' (risk={spec.risk}) paused for human approval.", latency_ms=..., metadata={"action": "pause", "risk": spec.risk})`；
       - 其他非法返回值 -> 立即抛出 `UserError`。
     - 若未配置 `approval_handler`（`None`）：
       - 直接返回 `GuardrailDecision(tripwire=True, reason=f"Tool '{spec.name}' (risk={spec.risk}) requires human approval.", latency_ms=..., metadata={"action": "pause", "risk": spec.risk})`。
5. **默认放行**：
   - 返回 `GuardrailDecision(tripwire=False, latency_ms=..., metadata={"action": "allow", "risk": spec.risk})`。

---

### 3.4 新增模块：`src/core/hooks.py`

#### 3.4.1 `BaseMiddleware` 与 `MiddlewareChain`

```python
class BaseMiddleware:
    """Middleware Protocol 的默认空实现基类，业务中间件按需覆写对应钩子。"""

    name: str = "base_middleware"

    async def before_model(self, ctx: TurnContext) -> TurnContext:
        return ctx

    async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse:
        return response

    async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall:
        return call

    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
        return raw_output

    def on_run_end(self, run_id: str) -> None:
        """可选生命周期清理钩子：单次运行退出（含异常/取消/挂起）时由 Runner 调用。"""


class MiddlewareChain:
    """按洋葱模型调度 Middleware 管线：before_* 正序，after_* 逆序。"""

    def __init__(self, middlewares: Sequence[Middleware] | None = None) -> None: ...

    @property
    def middlewares(self) -> tuple[Middleware, ...]: ...

    def __len__(self) -> int: ...
    def __bool__(self) -> bool: ...

    async def run_before_model(self, ctx: TurnContext) -> TurnContext: ...
    async def run_after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse: ...
    async def run_before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall: ...
    async def run_after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str: ...
    async def cleanup_run(self, run_id: str) -> None: ...
```

- **执行顺序契约**（设有 `[M1, M2, M3]`）：
  - `run_before_model`：`M1 -> M2 -> M3`
  - `run_after_model`：`M3 -> M2 -> M1`
  - `run_before_tool`：`M1 -> M2 -> M3`
  - `run_after_tool`：`M3 -> M2 -> M1`
- **`cleanup_run(run_id)`**：按逆序检测每个 middleware 的可选方法 `getattr(mw, "on_run_end", None)`（不修改冻结的 `Middleware` Protocol，第三方无此方法自动跳过），兼容同步与异步 `on_run_end`，单个清理回调异常不阻断其余中间件的清理。

#### 3.4.2 `TokenBudgetMiddleware`

```python
class TokenBudgetMiddleware(BaseMiddleware):
    """基于 RunConfig.max_total_tokens 在模型调用前后实施硬预算控制。"""

    name: str = "token_budget"

    async def before_model(self, ctx: TurnContext) -> TurnContext: ...
    async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse: ...
```

- **统计口径**：`consumed = ctx.snapshot.total_input_tokens + ctx.snapshot.total_output_tokens`（注：`Runner` 在调用 `after_model` 之前已完成本轮 `response.usage` 累加，确保账本准确且不重复计费）。
- **阈值边界**：
  - `limit = ctx.config.max_total_tokens`；当 `limit is None` 时不做限制直接透传。
  - `before_model`：若 `limit <= 0` 或 `consumed >= limit`，在发起收费模型请求前立即抛出 `TokenBudgetExceeded(f"Token budget exceeded before model call: consumed={consumed}, limit={limit}.")`。
  - `after_model`：若 `consumed > limit`，立即抛出 `TokenBudgetExceeded(f"Token budget exceeded after model call: consumed={consumed}, limit={limit}.")`。（严格区分 `>=` 与 `>`：允许刚好耗尽 `consumed == limit` 的最后一轮正常完成最终回复；若还需发起下一轮则会在下轮 `before_model` 被拦截。）

#### 3.4.3 `DoomLoopMiddleware`

```python
@dataclass
class _DoomLoopState:
    last_signature: tuple[str, str] | None = None
    consecutive_same_calls: int = 0
    consecutive_errors: int = 0


class DoomLoopMiddleware(BaseMiddleware):
    """按 run_id 隔离的死循环熔断中间件：检测连续重复工具调用与连续工具报错。"""

    name: str = "doom_loop"

    def __init__(
        self,
        *,
        error_prefixes: tuple[str, ...] = ("Tool error", "Error:"),
    ) -> None: ...

    @property
    def active_run_count(self) -> int:
        """当前内存中追踪的活跃 run_id 数量（供测试断言 Run 结束后零内存泄漏）。"""

    def on_run_end(self, run_id: str) -> None:
        """清理指定 run_id 的内部状态，防止长驻进程内存泄漏。"""

    async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall: ...
    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str: ...
```

- **参数规范化 `_canonicalize_args(call: ToolCall) -> str`**：
  - 若 `"_parse_error" not in call.arguments`，尝试 `json.dumps(call.arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"))`（使 `{"a": 1, "b": 2}` 与 `{"b":2,"a":1}` 归并同一签名）；失败或含 `"_parse_error"` 时回退为 `call.arguments_json.strip()`。
- **连续相同调用判定（`before_tool`）**：
  - `threshold = ctx.config.doom_loop_threshold`；`threshold <= 0` 时视为禁用检测。
  - 取 `state = self._states.setdefault(ctx.snapshot.run_id, _DoomLoopState())`。
  - 计算 `sig = (call.name, _canonicalize_args(call))`；与 `state.last_signature` 相同则 `consecutive_same_calls += 1`，否则重置为 `1` 并更新 `last_signature = sig`。
  - 当 `state.consecutive_same_calls >= threshold` 时抛出 `DoomLoopDetected(...)`。
- **连续报错判定（`after_tool`）**：
  - `threshold = ctx.config.doom_loop_threshold`；`threshold <= 0` 时直接返回 `raw_output`。
  - 若 `raw_output.startswith(self._error_prefixes)`：`state.consecutive_errors += 1`；否则归零 `state.consecutive_errors = 0`。
  - 当 `state.consecutive_errors >= threshold` 时抛出 `DoomLoopDetected(...)`。
- **并发隔离与防泄漏**：状态表严格以 `ctx.snapshot.run_id` 为键，同一 `DoomLoopMiddleware` 实例挂载于同一 `Runner` 支持多协程并发运行零串扰；`Runner` 在任意退出路径（`completed` / `paused` / `tripped` / `cancelled` / `failed` / 异常）的 `finally` 中必调 `cleanup_run(snapshot.run_id)`，使 `active_run_count` 归零。

---

### 3.5 修改模块：`src/core/runner.py`

#### 3.5.1 新增与扩展公开接口签名

```python
class Runner:
    def __init__(
        self,
        provider: ModelProvider,
        *,
        tracer: JsonlTracer | None = None,
        token_counter_factory: Callable[[str], TokenCounter] = create_token_counter,
        include_strict_tool_flag: bool = False,
        raise_on_limit: bool = False,
        middlewares: list[Middleware] | None = None,
        raise_on_guardrail: bool = False,
    ) -> None: ...

    async def resume_from_snapshot(
        self,
        agent: Agent,
        snapshot: RunSnapshot,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
    ) -> RunSnapshot: ...

    def resume_streamed_from_snapshot(
        self,
        agent: Agent,
        snapshot: RunSnapshot,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
    ) -> StreamedRunResult: ...
```

> `run()`、`run_streamed()`、`as_tool()` 签名保持 100% 向后兼容；`resume_from_snapshot` 与 `resume_streamed_from_snapshot` 共用同一 `_prepare_resume()` 校验与挂起结清逻辑及 `_execute_loop()` 主循环。

---

## 4. 关键状态流转与集成契约

### 4.1 单轮完整管线顺序（`_execute_loop`）

```
外层 try:
  循环 while True:
    1. 检查外部 cancel_event.is_set() -> status="cancelled", termination_reason="cancelled_by_event", break
    2. 检查 snapshot.turn_count >= config.max_turns -> status="failed" (+ raise_on_limit 时抛 MaxTurnsExceeded), break
    3. 编译 active_agent.output_type -> output_schema
    4. snapshot.turn_count += 1; snapshot.active_agent = active_agent.name; turn_index = snapshot.turn_count
    5. 构造 TurnContext(..., last_compact_turn=snapshot.last_compact_turn, cancel_event=cancel_event)
    6. 发射 turn_start (Trace + StreamEvent)
    7. [输入护栏] 若 should_run_input_guardrails 为 True:
         - 置 should_run_input_guardrails = False
         - input_text = snapshot.messages 中最后一条 role=="user" 非空文本（无则 ""）
         - 7a. blocking 输入护栏按声明顺序执行（短路）：
               命中 tripwire=True -> 零模型调用！
               发射 guardrail_tripwire (Trace + StreamEvent, stage="input")
               置 snapshot.status="tripped", termination_reason=f"input_guardrail:{gr.name}:..."
               若 raise_on_guardrail -> raise GuardrailTripwireTriggered(gr.name, "input", reason)
               break
    8. [Middleware] ctx = await middleware_chain.run_before_model(ctx)   # 正序
    9. [模型调用 + parallel 输入护栏]
         - 若无 parallel 输入护栏：
             response = await _call_model_turn(ctx, output_schema, cancel_event, ...)
             若 response is None -> status="cancelled", termination_reason="cancelled_midstream", break
         - 若有 parallel 输入护栏：
             创建内部独立 guardrail_cancel_event = asyncio.Event()（严禁触碰外部 cancel_event！）
             并发运行 model_task = _call_model_turn(..., cancel_event=cancel_event, internal_cancel_event=guardrail_cancel_event)
             与所有 parallel_guardrail_tasks（完整竞态收口规则见 4.2 节）
             * 若任一 parallel 护栏命中 tripwire=True ->
                 guardrail_cancel_event.set() 中断流，回收全部任务，丢弃残缺/未提交响应（绝不写入 snapshot.messages），
                 发射 guardrail_tripwire (Trace + StreamEvent, stage="input")，
                 置 snapshot.status="tripped"（非 "cancelled"），
                 若 raise_on_guardrail -> raise GuardrailTripwireTriggered(gr.name, "input", reason)，
                 break
             * 若外部 cancel_event 触发且无护栏命中 ->
                 取消回收全部任务，置 status="cancelled", termination_reason="cancelled_midstream", break
             * 若 model_task 先完成 -> 必须等待全部剩余 parallel 护栏均返回 tripwire=False 方可继续
   10. 累加 response.usage 至 snapshot.total_input_tokens / total_output_tokens / cached_input_tokens
   11. [Middleware] response = await middleware_chain.run_after_model(ctx, response)  # 逆序
       （置于追加 assistant 消息之前，防止 TokenBudgetExceeded 遗留无配对响应的悬空 tool_calls）
   12. 追加 Message(role="assistant", ...) 至 snapshot.messages
   13. next_step = await _execute_turn_actions(ctx, response, cancel_event, event_sink, parent_run_id)
   14. 发射 turn_end (StreamEvent, usage=response.usage)
   15. 分支处理 next_step：
         - _NextStepPaused:
             snapshot.pending_approvals.extend(next_step.pending)
             snapshot.status = "paused"
             snapshot.termination_reason = f"pending_approval:{','.join(p.tool_name for p in next_step.pending)}"
             发射 paused (Trace + StreamEvent, reason=..., snapshot=snapshot)
             break
         - _NextStepFinalOutput:
             a) 若 output_schema is not None: 执行 validate_text + 自愈重试（先暂存 parsed_output）
             b) [输出护栏] 按声明顺序阻塞执行 active_agent.output_guardrails：
                命中 tripwire=True ->
                  撤回本轮刚追加的违规最终 assistant 消息（确保历史与 final_output 不泄漏违规正文）；
                  snapshot.final_output_parsed = None；
                  snapshot.status = "tripped"；
                  snapshot.termination_reason = f"output_guardrail:{gr.name}:..."；
                  发射 guardrail_tripwire (Trace + StreamEvent, stage="output")；
                  若 raise_on_guardrail -> raise GuardrailTripwireTriggered(gr.name, "output", reason)；
                  break
             c) 全部通过 -> 若 output_schema is not None 写入 snapshot.final_output_parsed = parsed_output；
                snapshot.status = "completed", termination_reason = "final_output", break
         - _NextStepHandoff:
             active_agent = next_step.new_agent; snapshot.active_agent = active_agent.name
             validation_retries = 0
             should_run_input_guardrails = config.run_handoff_input_guardrails
             continue
         - _NextStepHandoffLimitReached / _NextStepRunAgain: 沿用既有语义
    finally (单轮):
      snapshot.last_compact_turn = ctx.last_compact_turn

  捕获 (TokenBudgetExceeded, DoomLoopDetected):
    置 snapshot.status = "failed" 与明确 termination_reason；
    发射 token_budget_exceeded / doom_loop_detected Trace 事件；
    若 self._raise_on_limit: 发射 run_end Trace 后 re-raise；否则 break 正常发射 run_end 并返回 snapshot

  捕获 GuardrailTripwireTriggered:
    若 snapshot.status != "tripped"，补置 snapshot.status = "tripped" 与 termination_reason；
    发射 run_end Trace 后 re-raise

  捕获 asyncio.CancelledError:
    保持既有取消处理并 re-raise

外层 finally:
  await self._middleware_chain.cleanup_run(snapshot.run_id)  # 任意退出路径 100% 清理，零泄漏
```

### 4.2 `parallel` 输入护栏竞态收口协议（零绕过 + 零误标 `"cancelled"`）

1. `_call_model_turn` 接收可选内部参数 `internal_cancel_event: asyncio.Event | None = None`，流消费时同时监听外部 `cancel_event` 与 `internal_cancel_event`（任一置位立即取消 `consume_task` 并回收，确保底层 HTTP 流立即关闭）。
2. 并行执行循环维护 `pending: set[asyncio.Task[Any]] = {model_task, *gr_tasks}`：
   - 每次 `done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)`：
   - **优先检查已完成的护栏任务**：
     - 若某护栏抛出异常 -> 置 `guardrail_cancel_event.set()`，取消并回收全部 `pending` 任务后重新抛出该异常；
     - 若某护栏返回 `decision.tripwire is True` -> 记录 `(gr, decision)`，立即 `guardrail_cancel_event.set()`，取消并 `await` 回收 `model_task` 与其余护栏任务（屏蔽取消异常），**绝不写入 `snapshot.messages`**，按 `"tripped"` 收口！
   - **检查 `model_task`**：
     - 若 `model_task` 抛出异常 -> 取消并回收剩余护栏任务后重新抛出异常；
     - 若 `model_task` 返回 `None`（表明被取消）：
       - 仅当所有已结束护栏均未命中且外部 `cancel_event` 已置位时，取消剩余护栏任务并按 `"cancelled"` 退出；
     - 若 `model_task` 正常返回 `ModelResponse`：**暂存 `model_response`，继续循环等待剩余 `gr_tasks` 全部完成**，防止“模型快于护栏”导致安全护栏被绕过。
3. 仅当 `model_task` 返回有效 `ModelResponse` 且**全部** `gr_tasks` 均返回 `tripwire=False` 时，本阶段才算通过并交出 `model_response`。
4. **严格不变量**：整个流程中任何代码路径都**绝不调用 `cancel_event.set()`**；因此只要是护栏触发，调用方持有的 `cancel_event.is_set()` 必然保持 `False`，`snapshot.status` 必然为 `"tripped"`。

### 4.3 工具调度加固细节（`_execute_function_tools`）

针对本轮分类出的 `calls = [(call_0, spec_0), ..., (call_{N-1}, spec_{N-1})]`：

1. **阶段 1 — 预处理（按原序 `0..N-1` 串行）**：
   - 检查外部 `cancel_event`：若已置位则直接标记为 `"Tool execution skipped: run was cancelled."`。
   - 调用 `call_i = await middleware_chain.run_before_tool(ctx, call_i, spec_i)`（正序；`DoomLoopMiddleware` 在此严格按序计数）。
   - 依次执行 `ctx.agent.tool_guardrails`：
     - 若返回 `tripwire=True` 且 `decision.metadata.get("action") == "pause"`：
       - 记录 `PendingApproval(execution_key=f"{snapshot.run_id}:{turn_index}:{call_i.id}", tool_call_id=call_i.id, tool_name=call_i.name, arguments_json=call_i.arguments_json, kind="approval", reason=decision.reason)`；
       - 标记槽位 `i` 为 `PAUSED`（不执行该工具，也不写入 `role="tool"`）；继续预处理同轮其余工具。
     - 若返回 `tripwire=True` 且 `action != "pause"`（硬阻断）：
       - 发射 `guardrail_tripwire`（`stage="tool_input"`）Trace 与 StreamEvent；
       - 若 `self._raise_on_guardrail` 为 `True`，立即抛出 `GuardrailTripwireTriggered(gr.name, "tool_input", decision.reason)`；
       - 否则标记槽位 `i` 为 `BLOCKED`，文本为 `f"Tool blocked by guardrail '{gr.name}': {decision.reason}"`（reason 为空则省略冒号后内容），不执行工具。
     - 全部通过：若 `spec_i.risk == "read_only"` 归入 `read_only_batch`，否则（`write_local` / `exec_sandbox` / `destructive`）归入 `serial_batch`。
2. **阶段 2 — 分级执行与单工具超时**：
   - `read_only_batch` 使用 `asyncio.gather(*(...))` 并发执行；
   - `serial_batch` 按原序逐个 `await` 串行执行（防并发写竞态破坏本地/沙箱状态）；
   - 单工具调用统一包裹超时保护：
     ```python
     output = await asyncio.wait_for(
         spec.handler(call.arguments, ctx),
         timeout=ctx.config.tool_timeout_sec,
     )
     ```
     - `asyncio.CancelledError` 绝不吞掉，直接传播；
     - `TimeoutError`（Python 3.12 中与 `asyncio.TimeoutError` 等价）捕获为受控错误：`err = ToolTimeoutError(f"Tool '{spec.name}' timed out after {ctx.config.tool_timeout_sec}s.")`，`output = f"Tool error ({spec.name}): {err}"`，`is_error = True`，并在 Trace 中标记 `timed_out=True, error_type="ToolTimeoutError"`；
     - 其他 `Exception` 沿用既有格式 `f"Tool error ({spec.name}): {exc}"`。
3. **阶段 3 — 后置治理与按原序回写（严格 `0..N-1`）**：
   - `PAUSED` 槽位：跳过回写（已收拢至 `paused_approvals`）。
   - `BLOCKED` 槽位：直接回填 `Message(role="tool", ...)` 并发射 `tool_call_output` 流事件（工具未执行，跳过 `tool_output_guardrails` 与 `after_tool`）。
   - 已执行槽位（含超时与业务错误输出）：
     1. 依次执行 `ctx.agent.tool_output_guardrails`：
        - 命中 `tripwire=True` 时发射 `guardrail_tripwire`（`stage="tool_output"`）Trace 与 StreamEvent；
        - 若 `self._raise_on_guardrail` 为 `True`：立即抛出 `GuardrailTripwireTriggered(gr.name, "tool_output", decision.reason)`；
        - 若 `isinstance(decision.metadata.get("redacted_output"), str)`：将 `output` 替换为脱敏文本并继续后续 `tool_output_guardrails`（支持多条脱敏规则串联）；
        - 否则：将 `output` 替换为 `f"Tool output blocked by guardrail '{gr.name}': {decision.reason}"`（reason 为空省略后缀）并停止后续 `tool_output_guardrails`。
     2. 调用 `output = await middleware_chain.run_after_tool(ctx, call, output)`（逆序；`DoomLoopMiddleware` 按确定性原序统计连续 `"Tool error"`）。
     3. 向 `snapshot.messages` 追加 `Message(role="tool", name=call.name, tool_call_id=call.id, content=output)`，发射 `tool_call` / `tool_error` Trace 与 `tool_call_output` StreamEvent。
4. **同轮混合 `paused` 与 `handoff` 保护**：
   - 若本轮产生任意 `paused_approvals`，`_execute_turn_actions` 对同轮附带的 `handoff_calls` 回填 `"Handoff deferred: another tool call in this turn requires human approval first."`（维护 `tool_call_id` 完整配对且保持 `active_agent` 不变），随后返回 `_NextStepPaused(pending=paused_approvals)`。

### 4.4 统一 `paused -> resume` 与 `completed` 续聊状态机

#### 4.4.1 按 `handoffs` 图反查 `active_agent`

```python
def _find_agent_in_graph(root_agent: Agent, target_name: str) -> Agent | None:
    """从 root_agent 出发按 BFS 遍历 handoffs 图反查目标 Agent（以 id(agent) 防环）。"""
```
- 支持传入根 `Agent`（即便挂起/完成前发生过多跳 Handoff）或直接传入当前 `active_agent`；
- 遍历 `agent.handoffs` 同时兼容裸 `Agent` 与 `Handoff.target_agent`；
- 若图中无法找到 `snapshot.active_agent`，立即抛出 `UserError`。

#### 4.4.2 恢复前置校验（无副作用 Fail-Fast，任何失败均不修改原 `snapshot`）

| `snapshot.status` | 合法条件 | 非法时行为 |
| :--- | :--- | :--- |
| `"paused"` | `snapshot.pending_approvals` 非空；`user_input is None`；`resolutions` 非空；无重复 `execution_key`；全部 `execution_key` 均存在于 `snapshot.pending_approvals`；`decision == "provide_result"` 时 `result_text is not None`；`decision == "approve"` 时工具名存在于 `active_agent.tools` | 立即抛 `UserError`，原 `snapshot` 保持不变 |
| `"completed"` | `user_input` 为非空字符串（或非 `None`，且 `not resolutions`）；`snapshot.pending_approvals` 为空 | 立即抛 `UserError`，原 `snapshot` 保持不变 |
| `"running"` / `"tripped"` / `"cancelled"` / `"failed"` | Step 2 内存恢复不支持 | 立即抛 `UserError` |

#### 4.4.3 `paused` 挂起项结清与续跑

按 `snapshot.pending_approvals` 原序处理每个被本次 `resolutions` 命中的 `pending`：
- 从 `pending.arguments_json` 反序列化参数重建 `ToolCall(id=pending.tool_call_id, name=pending.tool_name, arguments_json=pending.arguments_json, arguments=parsed_args)`；
- **`decision == "approve"`**：
  - 发射 `tool_call_start` 流事件，直接执行 `spec.handler(call.arguments, ctx)`（**跳过已通过的前置 `tool_guardrails` 防止重复 `pause` 死循环**），套用 `asyncio.wait_for(..., timeout=config.tool_timeout_sec)`、`active_agent.tool_output_guardrails` 与 `middleware_chain.run_after_tool`；
  - 将结果回填为 `Message(role="tool", name=call.name, tool_call_id=call.id, content=output)`，发射 `approval_resolved` + `tool_call`/`tool_error` Trace 与 `tool_call_output` 流事件。
- **`decision == "reject"`**：
  - 不执行工具，回填 `Message(role="tool", ..., content=f"Tool call '{call.name}' rejected by human approval: {resolution.reason}")`（reason 为空省略冒号后缀），发射 `approval_resolved` Trace 与 `tool_call_output` 流事件。
- **`decision == "provide_result"`**：
  - 不执行工具，直接回填 `Message(role="tool", ..., content=resolution.result_text)`，发射 `approval_resolved` Trace 与 `tool_call_output` 流事件。
- 从 `snapshot.pending_approvals` 移除已结清项：
  - **部分裁决（Partial Resolution）**：若 `snapshot.pending_approvals` 仍非空，保持 `snapshot.status = "paused"`、发射 `paused` 与 `run_end` 事件、执行 `cleanup_run` 后直接返回 `snapshot`（不调用模型）。
  - **全部结清**：置 `snapshot.status = "running"`、`snapshot.termination_reason = ""`，以 `should_run_input_guardrails = False`、`active_agent = resolved_agent` 进入 `_execute_loop` 继续下一轮推理。

#### 4.4.4 `completed` 多轮续聊（Thread Continuation）

- 追加 `Message(role="user", content=user_input)` 至 `snapshot.messages`；
- 重置 `snapshot.status = "running"`、`snapshot.termination_reason = ""`、`snapshot.final_output_parsed = None`；
- 保持 `snapshot.turn_count` 单调递增（确保 `execution_key` 跨续聊全局唯一）、保留既有 Token 账本与 `last_compact_turn`；
- 以 `should_run_input_guardrails = True`、`active_agent = resolved_agent` 进入 `_execute_loop`。

### 4.5 `raise_on_guardrail` 与 `raise_on_limit` 统一矩阵

| 触发事件 | `raise_on_guardrail=False`（默认） | `raise_on_guardrail=True` |
| :--- | :--- | :--- |
| `input_guardrail` (`blocking`/`parallel`) 命中 | `status="tripped"`，返回快照 | `status="tripped"`，抛 `GuardrailTripwireTriggered(..., stage="input")` |
| `output_guardrail` 命中 | `status="tripped"`、`final_output_parsed=None`、撤回违规回复，返回快照 | 同左，并抛 `GuardrailTripwireTriggered(..., stage="output")` |
| `tool_guardrail` 硬拦截（`action != "pause"`） | 不执行工具，回填阻断 `role="tool"` 消息，继续主循环 | `status="tripped"`，抛 `GuardrailTripwireTriggered(..., stage="tool_input")` |
| `tool_guardrail` 挂起（`action == "pause"`） | 记录 `PendingApproval`，`status="paused"`，干净返回 | **同左**（HITL 挂起属于正常审批流，不抛出异常） |
| `tool_output_guardrail` 命中 | 脱敏（`redacted_output`）或替换为阻断说明，继续主循环 | `status="tripped"`，抛 `GuardrailTripwireTriggered(..., stage="tool_output")` |

| 韧性边界事件 | `raise_on_limit=False`（默认） | `raise_on_limit=True` |
| :--- | :--- | :--- |
| `TokenBudgetMiddleware` 抛出 `TokenBudgetExceeded` | `status="failed"`、`termination_reason="token_budget_exceeded:..."`，返回快照 | `status="failed"`，透出 `TokenBudgetExceeded` |
| `DoomLoopMiddleware` 抛出 `DoomLoopDetected` | `status="failed"`、`termination_reason="doom_loop_detected:..."`，返回快照 | `status="failed"`，透出 `DoomLoopDetected` |

### 4.6 `JsonlTracer` 观测事件扩展

全部新增 Trace 事件均通过 `self._emit_trace(..., parent_run_id=parent_run_id)` 写入：
- `guardrail_tripwire`：`data = {"stage": "input"|"tool_input"|"tool_output"|"output", "guardrail": str, "reason": str, "latency_ms": float, ...}`（输入护栏含 `mode`，工具护栏含 `tool` 与 `tool_call_id`）。
- `paused`：`data = {"pending_count": int, "pending_keys": list[str], "tools": list[str], "reason": str}`。
- `approval_resolved`：`data = {"execution_key": str, "tool": str, "tool_call_id": str, "decision": str, "reason": str}`。
- `token_budget_exceeded`：`data = {"consumed_tokens": int, "max_total_tokens": int | None, "error": str}`。
- `doom_loop_detected`：`data = {"threshold": int, "error": str}`。

---

## 5. 边界条件、错误兜底与并发/取消要求

1. **提取终态回复安全兜底**：`_extract_final_output(snapshot)` 在 `snapshot.status == "tripped"` 时必须返回 `""`，避免 `StreamedRunResult.final_output` 返回历史旧回复或被拦截内容。
2. **输出护栏与 `output_type` 重试顺序**：`output_guardrails` 仅在结构化校验通过后执行；校验失败触发自愈重试时不执行 `output_guardrails`。
3. **半截流与取消隔离**：
   - `RetryingModelProvider` 绝不在已产出 `text_delta` / `tool_call_delta` 后重试，绝不吞 `asyncio.CancelledError`。
   - `Runner` 的 `parallel` 输入护栏绝不调用外部 `cancel_event.set()`，外部取消与护栏熔断状态严格区分（`"cancelled"` vs `"tripped"`）。
4. **单工具超时不破坏取消传播**：`asyncio.wait_for` 仅捕获 `TimeoutError`，严禁捕获 `asyncio.CancelledError`；外部取消事件或 Task cancel 必须立刻向上传播并清理子协程。
5. **同实例高并发与内存零泄漏**：
   - `Runner` 与内置 `Middleware`（含 `DoomLoopMiddleware`）支持同一实例并发执行多个 `run()` / `run_streamed()` / `resume_from_snapshot()`；
   - `should_run_input_guardrails`、`validation_retries`、`guardrail_cancel_event`、`parent_run_id` 均为协程栈局部变量，禁止挂载到 `self`；
   - 任何退出路径均调用 `cleanup_run(snapshot.run_id)` 释放按 `run_id` 索引的中间件状态。
6. **JSON 序列化不变量**：`RunSnapshot`（含 `pending_approvals` 与 `final_output_parsed`）经 `dataclasses.asdict(snapshot)` 后必须可直接 `json.dumps`，保证 Step 6 SQLite 落盘零适配成本。

---

## 6. `examples/02_guardrails_and_middleware.py` 范围

定位：简洁、可独立运行的端到端演示脚本（建议 120–170 行），与 `examples/01_runner_stream_and_handoff.py` 风格一致（读取 `.env` 并输出可读流事件与 Trace 统计，并支持 `--offline` 使用内置轻量 scripted provider 零密钥演示，方便本地快速验证）：

1. **Provider 接线**：使用 `RetryingModelProvider(OpenAICompatibleProvider(...), max_retries=2)` 演示独立重试装饰器装配。
2. **Runner 与 Middleware 接线**：挂载 `TokenBudgetMiddleware()` 与 `DoomLoopMiddleware()` 及 `JsonlTracer(log_path=Path(".runtime_data/examples/stage2_trace.jsonl"))`。
3. **演示场景（3 个精简片段）**：
   - **场景 A（输入护栏拦截）**：挂载 `@input_guardrail(mode="blocking")` 拦截注入/违规提示词，打印 `guardrail_tripwire` 事件与 `status == "tripped"`（零模型调用）。
   - **场景 B（分级风控 + HITL `paused -> resume` + 工具输出脱敏）**：配置 `RiskTieredToolGuardrail(pause_on_risk={"destructive"})` 与 `@tool_output_guardrail`（脱敏敏感密钥），演示只读工具自动放行、高危工具触发 `paused`、人工传入 `ApprovalResolution(decision="approve")` 调用 `resume_from_snapshot` 结清并完成任务。
   - **场景 C（输出护栏与多轮续聊）**：演示对 `completed` 快照追加新 `user_input` 续聊（或输出护栏拦截敏感输出），最后打印 `tracer.summarize()` 与 JSONL 路径。

---

## 7. 可测验收清单（AC1–AC7）

供开发自测与 QA 逐项核验（AC1–AC6 全部离线可测，零外网依赖）：

- **AC1（`RetryingModelProvider` 指数退避、`Retry-After` 与半截流安全边界）**：
  - 模拟 408 / 429 / 500 / 502 / 503 / 504 与 `httpx.TimeoutException` / `httpx.NetworkError`，验证在 `max_retries` 内重试并最终成功产出完整响应；400 / 401 / 403 / 404 零重试立即抛出 `ProviderHTTPError`。
  - 注入确定性 `sleep_fn` 与 `rng`，验证指数退避 + jitter 数值精确，验证 `OpenAICompatibleProvider` 透传 `Retry-After`（数字秒数与 HTTP-date 及 `max_delay_sec` 夹紧）优先于默认退避。
  - **半截流红线**：底层流先产出 1 个 `text_delta`（或 `tool_call_delta`）再抛 `httpx.NetworkError` / `TimeoutException`，验证 `RetryingModelProvider` **调用次数 == 1（零重试）** 并立即抛出异常，消费方绝不收到重复文本。
  - **取消红线**：退避睡眠期与流消费期触发 `asyncio.CancelledError` 时直接向上传播且底层流已关闭。

- **AC2（输入护栏 `blocking` vs `parallel`、独立取消信号与 Handoff 集成）**：
  - `mode="blocking"` 命中时：`provider.calls == []`（零模型调用），`snapshot.status == "tripped"`，发射 `guardrail_tripwire` 流事件与 Trace。
  - `mode="parallel"` 命中时（慢模型流场景）：底层流被迅速关闭（`stream_closed_count == 1`），外部传入的 `cancel_event.is_set() is False`，`snapshot.status == "tripped"`（非 `"cancelled"`），`snapshot.messages` 不含残缺 `assistant` 消息，发射 `guardrail_tripwire` 流事件与 Trace。
  - `mode="parallel"` 慢护栏竞态场景（模型流在护栏完成前已结束，但护栏最终返回 `tripwire=True`）：仍置 `snapshot.status == "tripped"` 且丢弃模型输出不入历史。
  - Handoff 场景：`config.run_handoff_input_guardrails=True` 时触发目标 Agent 的 `input_guardrails`；为 `False` 时跳过。
  - `raise_on_guardrail=True` 时 `run()` 与 `run_streamed()` 均抛出 `GuardrailTripwireTriggered(..., stage="input")`。

- **AC3（`RiskTieredToolGuardrail`、工具输入/输出护栏与分级并发/串行/超时调度）**：
  - `RiskTieredToolGuardrail` 硬阻断 `rm -rf /`、fork bomb、`:(){ :|:& };:`、`mkfs`、`dd if=`、`curl ... | sh`（即使配置永远返回 `"approve"` 的 `approval_handler` 亦无法绕过）。
  - 只读挂载路径 `/sandbox/uploads` 写保护拦截 `write_local` 路径写入（含 `/sandbox/uploads/../uploads/secret.txt` 路径穿越归一化）及 Shell 重定向/删除写入；**放行** `cat /sandbox/uploads/data.csv` 等只读命令。
  - 同轮多个 `read_only` 工具经 `asyncio.gather` 真并发执行（记录并发活跃数 >= 2）；多个非只读工具（`write_local` / `exec_sandbox` / `destructive`）严格串行执行（并发活跃数 == 1）；混合调用最终按模型原始 `tool_calls` 顺序回写 `snapshot.messages`。
  - 单工具耗时超过 `config.tool_timeout_sec` 时触发超时兜底，回填 `"Tool error (...): ... timed out ..."` 且不中断主循环；外部取消仍正常传播 `CancelledError`。
  - `ToolOutputGuardrail` 命中：返回 `metadata["redacted_output"]` 时脱敏替换写入历史与 `after_tool`；未提供时替换为阻断说明，敏感原文绝不出现在 `snapshot.messages`。

- **AC4（输出护栏与 `output_type` 顺序契约）**：
  - 同时配置 `output_type` 与 `output_guardrails`：先执行结构化校验与自愈重试；校验通过后再执行 `output_guardrails`。
  - `output_guardrails` 命中：`snapshot.status == "tripped"`、`snapshot.final_output_parsed is None`、违规 `assistant` 文本不残留在 `snapshot.messages`、`StreamedRunResult.final_output == ""`，发射 `guardrail_tripwire`（`stage="output"`）流事件与 Trace；`raise_on_guardrail=True` 时抛出 `GuardrailTripwireTriggered(..., stage="output")`。

- **AC5（`MiddlewareChain`、`TokenBudgetMiddleware` 与 `DoomLoopMiddleware` 隔离与防泄漏）**：
  - 多中间件 `[M1, M2]` 严格按 `before_model: M1->M2`、`after_model: M2->M1`、`before_tool: M1->M2`、`after_tool: M2->M1` 顺序执行。
  - `TokenBudgetMiddleware`：超限在 `before_model`（`consumed >= limit`）与 `after_model`（`consumed > limit`）准确抛出 `TokenBudgetExceeded`（刚好等于上限允许完成最终输出）；在 `Runner` 中分别验证 `raise_on_limit=False`（`status == "failed"`）与 `raise_on_limit=True`（抛出 `TokenBudgetExceeded`）。
  - `DoomLoopMiddleware`：
    - 连续相同 `(tool_name, canonical_args_json)`（含 JSON 键序差异）达到 `doom_loop_threshold` 次触发 `DoomLoopDetected`；参数变化后重置计数；
    - 连续 `"Tool error"` 报错（含超时错误）达到 `doom_loop_threshold` 次触发 `DoomLoopDetected`；成功输出后重置计数；
    - 并发两场 `Runner.run` 共享同一 `DoomLoopMiddleware` 实例，Run A 报错/重复不串扰 Run B；全部运行结束（含 completed / paused / tripped / failed / cancelled / 异常）后 `active_run_count == 0`。

- **AC6（统一 `paused -> resume` HITL 机制与 `completed` 多轮续聊）**：
  - `RiskTieredToolGuardrail(pause_on_risk={"destructive"})` 验证：
    - 配置同步/异步 `approval_handler` 时支持 `"approve"` / `"reject"` / `"pause"`（及 `bool`）即时裁决；
    - 未配置或返回 `"pause"` 时：生成 `PendingApproval(execution_key=f"{run_id}:{turn_index}:{call.id}", kind="approval", ...)`，保留同轮已就绪其他工具结果，挂起工具零执行，`snapshot.status == "paused"`，发射 `paused` 流事件与 Trace（`raise_on_guardrail=True` 时仍干净暂停不抛异常），且 `json.dumps(asdict(snapshot))` 成功。
  - `Runner.resume_from_snapshot` 与 `resume_streamed_from_snapshot`：
    - 经 Handoff 切换后的 `paused` 快照，从根 `Agent` 传入可准确沿 `handoffs` 图反查 `active_agent`（含循环引用图防死循环）；
    - 完整覆盖 `approve`（执行且受超时/`tool_output_guardrails`/`after_tool` 保护，不重复触发 `pause`）、`reject`（零执行并回告拒绝消息）、`provide_result`（零执行并注入人工结果），以及多挂起项分步部分裁决；
    - 对 `completed` 快照传入新 `user_input` 完成多轮续聊（保留历史、`turn_count` 递增、新输入重新触发 `input_guardrails`）；
    - 非法状态、`paused` 混传 `user_input`、未知/重复 `execution_key`、`provide_result` 缺少 `result_text` 均 Fail-Fast 抛 `UserError` 且不污染原 `snapshot`。

- **AC7（示例脚本与工程质量门禁）**：
  - `examples/02_guardrails_and_middleware.py` 在 `--offline` 模式下端到端运行成功，完整展示 `RetryingModelProvider`、四层 Guardrails、`Middleware` 与 `paused -> resume` 闭环。
  - 在仓库虚拟环境（`D:\Open-agent\Open-agent\.venv`）执行 `mypy src`、`ruff check src tests examples`、`pytest` 全部零错误通过，Step 0 / Step 1 所有既有单测零回归。
