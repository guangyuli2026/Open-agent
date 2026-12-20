"""轻量异步 Docker 沙箱模块公开导出入口。

架构位置与上下游关系：
  - 统一对外暴露三分区路径守卫（`path_guard.py`）、宿主机异步控制面（`manager.py`）
    与无状态工具工厂（`tools.py`）的全部稳定公开符号。
  - 注：`src/sandbox/execd.py` 为容器内独立零依赖执行脚本，故意不在此处导入，
    以保持其作为单文件只读挂载载荷的完全独立性。
"""

from __future__ import annotations

from src.sandbox.manager import (
    TRUNCATION_NOTICE_TEMPLATE,
    AsyncProcessHandle,
    AsyncSubprocessRunner,
    DockerSandbox,
    DockerSandboxConfig,
    check_docker_available,
    cleanup_expired_containers,
)
from src.sandbox.path_guard import (
    CONTAINER_EXECD_PATH,
    CONTAINER_SANDBOX_ROOT,
    READONLY_ZONES,
    SANDBOX_ZONES,
    WRITABLE_ZONES,
    RunSandboxDirs,
    SandboxError,
    SandboxPathError,
    ensure_run_dirs,
    is_forbidden_link,
    resolve_sandbox_path,
    validate_run_id,
)
from src.sandbox.tools import create_sandbox_tools

__all__ = [
    "CONTAINER_EXECD_PATH",
    "CONTAINER_SANDBOX_ROOT",
    "READONLY_ZONES",
    "SANDBOX_ZONES",
    "TRUNCATION_NOTICE_TEMPLATE",
    "WRITABLE_ZONES",
    "AsyncProcessHandle",
    "AsyncSubprocessRunner",
    "DockerSandbox",
    "DockerSandboxConfig",
    "RunSandboxDirs",
    "SandboxError",
    "SandboxPathError",
    "check_docker_available",
    "cleanup_expired_containers",
    "create_sandbox_tools",
    "ensure_run_dirs",
    "is_forbidden_link",
    "resolve_sandbox_path",
    "validate_run_id",
]
