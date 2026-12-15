# Phase 0 最小证伪探针实测报告

> **测试时间**：2026-12-15  
> **测试环境**：Windows + Python 3.12.7 + Docker Desktop 29.2.1 (`python:3.12-slim`)  
> **模型通道**：开发期使用中转站 `https://beeapi.ai/v1`（`gpt-6.2-sol`）；最终稳定压测与基准评测将切换至内网稳定模型。

---

## 1. 探针 3：Windows 异步 Docker + 超时强杀 + 卷重挂续跑（通过）

脚本：[probe3_async_docker.py](file:///e:/OpenAIagents/scripts/probes/probe3_async_docker.py)

- **容器冷启动**：Container #1 `425.6 ms`、Container #2 `288.8 ms`。
- **事件循环零阻塞**：执行 1.2s 容器内命令期间，每 100ms 心跳采集 14 次，`max_gap = 112.2 ms`（接近理论 100ms，完全无阻塞）。
- **目录与写保护隔离**：`/sandbox/uploads` 挂载 `:ro` 成功拦截写入（`exit=2: Read-only file system`）。
- **超时强杀与零僵尸**：容器内 `timeout -k 1 2 sh -c "sleep 60"` 准确返回 `exit=124`，宿主机 `docker rm -f` 后残留容器数 `0`。
- **计算与状态解耦续跑**：强杀 Container #1 后启动 Container #2 挂载同一宿主机 `workspace/`，无损读回 `survived_crash_42`。

**架构确认**：`asyncio.create_subprocess_exec("docker", ...)` + 宿主机按 `run_id` 挂载三目录方案在 Windows 上完全成立。

---

## 2. 探针 2：Tokenizer 精度与 Prompt Cache 可观测性（通过）

脚本：[probe2_tokenizer_cache.py](file:///e:/OpenAIagents/scripts/probes/probe2_tokenizer_cache.py)

- `tiktoken.encoding_for_model("gpt-6.2-sol")` 抛出 `KeyError`（未知别名）。
- 1,924-token 中英代码混合 Prompt 对账：
  - `o200k_base` 本地估算：`1925`（差 `+1`，**MAPE = 0.05%**）
  - `cl100k_base` 本地估算：`2101`（差 `+177`，MAPE = 9.20%）
- **缓存透传差异**：Probe 1a（流式 + `include_usage=True`）返回 `prompt_tokens_details.cached_tokens = 3293`；Probe 2（非流式）返回 `prompt_tokens_details: null`。

**架构确认**：
1. `gpt-6.2-sol` 确认使用 `o200k_base`，`TokenCounter` 需维护显式模型映射表而非仅依赖 `tiktoken.encoding_for_model()`；
2. Provider 层同时兼容解析 `prompt_tokens_details.cached_tokens`（OpenAI）与 `prompt_cache_hit_tokens`（DeepSeek），并优先基于流式 `include_usage` 采集指标。

---

## 3. 探针 1：SSE 流式、ToolCall Delta 与异步取消（部分确认，TTFT 抖动由内网稳定模型覆盖）

脚本：[probe1_stream_cancel.py](file:///e:/OpenAIagents/scripts/probes/probe1_stream_cancel.py)

- **1a（流式与 Usage）**：收到 `177` 个文本 chunk，TTFT `9843.0 ms`，Stream span `1201.3 ms`，返回完整 `usage` 块。
- **1b（流式 `tool_calls` delta）**：收到 `8` 个 delta 事件，正确拼接出 `{"0": {"id": "call_7dd9c7cc934b4b57bb543c498b3ac3df", "name": "sandbox_exec", "arguments": "{\"cmd\":\"echo hello_probe\"}"}}`。
- **1c（异步取消边界）**：因中转模型长文首包耗时超过 30s 触发 `TimeoutError`（`0 chunks`），在事件循环清理阶段触发取消，输出 `[worker] Caught CancelledError cleanly after 0 chunks.`；已修复脚本的超时清理逻辑（`asyncio.wait(FIRST_COMPLETED)` + `try/finally`）。
- **待内网模型阶段补验**：在稳定内网模型环境下，需再测一次 20-chunk 处 `Task.cancel()` 的 `abort_latency_ms` 与服务端实际计费口径。

---

## 4. 门禁裁决

Docker 异步隔离与卷续跑、`o200k_base` 精确计数、SSE 流式及标准 `tool_calls` delta 均已实证成立，**Phase 0 通过，正式冻结 `src/core/types.py` 与 `src/core/protocols.py`，进入 Week 1 开发**。
