"""沙箱宿主机三分区目录模型与反符号链接逃逸路径守卫。

架构位置与上下游关系：
  - 处于 `src/sandbox/` 最底层安全基座，零外部进程依赖，仅依赖 Python 标准库与 `src.core.exceptions.AgentRuntimeError`。
  - 为 `src/sandbox/manager.py` 的容器卷挂载（`ensure_run_dirs`）与宿主机文件读写（`resolve_sandbox_path`）提供强制路径隔离；
    同时提供 `SandboxError` / `SandboxPathError` 统一受控异常体系供 `src/sandbox/tools.py` 与 `Runner` 捕获处理。

核心安全不变量：
  1. 三分区隔离：每个 `run_id` 独立隔离在 `<workspace_root>/<run_id>/{uploads,workspace,outputs}` 下，
     其中 `uploads/` 仅允许只读访问，任何 `allow_write=True` 写请求一律拒绝。
  2. 逐级反符号链接逃逸：`is_forbidden_link` 结合 `is_symlink()`、`is_junction()` 与 `os.lstat()` 重解析点标签
     （覆盖 NTFS symlink、junction 及 WSL2/Docker Desktop `IO_REPARSE_TAG_LX_SYMLINK`），逐级检测路径的每一个组件，
     绝不依赖 Windows 下可能漏判 Linux 悬空符号链接的 `Path.resolve()`。
  3. Fail-Closed 原则：遇到无法安全检查的重解析点、权限异常、绝对路径、`..` 穿越、NTFS ADS 或 Windows 保留设备名一律拒止。
"""

from __future__ import annotations

import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath

from src.core.exceptions import AgentRuntimeError

# 沙箱三分区顶层目录白名单（分别对应只读输入区、主工作区、交付产物区）
SANDBOX_ZONES: tuple[str, ...] = ("uploads", "workspace", "outputs")
# 允许宿主机与工具写入的分区集合
WRITABLE_ZONES: frozenset[str] = frozenset({"workspace", "outputs"})
# 严格只读的输入分区集合（容器内同样挂载为 :ro）
READONLY_ZONES: frozenset[str] = frozenset({"uploads"})

# 容器内沙箱根目录与只读挂载的 execd 守护脚本路径
CONTAINER_SANDBOX_ROOT: str = "/sandbox"
CONTAINER_EXECD_PATH: str = "/sandbox/_execd.py"

# 合法 run_id 校验正则：首字符必须为字母或数字，长度 1..128，防目录穿越与 Docker label 注入
_RUN_ID_RE: re.Pattern[str] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")

# Windows 禁止穿越的重解析点标签：NTFS symlink、目录联接点（junction）、WSL2/Docker Linux symlink
_WINDOWS_FORBIDDEN_REPARSE_TAGS: frozenset[int] = frozenset(
    {
        0xA000000C,  # IO_REPARSE_TAG_SYMLINK
        0xA0000003,  # IO_REPARSE_TAG_MOUNT_POINT
        0xA000001D,  # IO_REPARSE_TAG_LX_SYMLINK
    }
)

# Windows 设备保留名（不区分大小写，剥离扩展名后匹配）
_WINDOWS_RESERVED_STEMS: frozenset[str] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


class SandboxError(AgentRuntimeError):
    """沙箱容器生命周期、执行协议或基础设施受控异常基类。"""


class SandboxPathError(SandboxError):
    """沙箱路径越界、只读区写入、符号链接逃逸或非法目录操作异常。"""


@dataclass(frozen=True)
class RunSandboxDirs:
    """单个 `run_id` 对应的宿主机三分区绑定目录集合。

    Attributes:
        run_id: 经 `validate_run_id` 校验通过的运行唯一标识。
        run_root: 宿主机上该运行的根目录规范绝对路径（`<workspace_root>/<run_id>`）。
        uploads_dir: 只读输入区绝对路径（容器内挂载至 `/sandbox/uploads:ro`）。
        workspace_dir: 主工作区绝对路径（容器内挂载至 `/sandbox/workspace:rw`）。
        outputs_dir: 交付产物区绝对路径（容器内挂载至 `/sandbox/outputs:rw`）。
    """

    run_id: str
    run_root: Path
    uploads_dir: Path
    workspace_dir: Path
    outputs_dir: Path


def _is_windows_reserved_name(segment: str) -> bool:
    """判断单个路径分段（去扩展名后）是否命中 Windows 保留设备名。

    Args:
        segment: 待检查的单个路径组件（不含路径分隔符）。

    Returns:
        命中保留设备名（如 `CON`、`nul.txt`、`COM1.log`）返回 `True`，否则返回 `False`。
    """
    # Windows 设备名匹配规则仅看首个 `.` 之前的主名，且忽略大小写
    stem = segment.split(".", 1)[0].upper()
    return stem in _WINDOWS_RESERVED_STEMS


def validate_run_id(run_id: str) -> str:
    """校验 `run_id` 合法性，防止目录穿越、Windows 保留名冲突与 Docker label 注入。

    Args:
        run_id: 调用方传入的运行标识字符串。

    Returns:
        校验通过的原始 `run_id` 字符串。

    Raises:
        SandboxPathError: `run_id` 为空、含非法字符、包含 `..`、以 `.` 结尾或命中 Windows 保留名时抛出。
    """
    if not isinstance(run_id, str) or not _RUN_ID_RE.fullmatch(run_id):
        raise SandboxPathError(
            f"Invalid run_id {run_id!r}: must match {_RUN_ID_RE.pattern!r}."
        )
    if ".." in run_id:
        raise SandboxPathError(f"Invalid run_id {run_id!r}: must not contain '..'.")
    if run_id.endswith("."):
        raise SandboxPathError(f"Invalid run_id {run_id!r}: must not end with '.'.")
    if _is_windows_reserved_name(run_id):
        raise SandboxPathError(
            f"Invalid run_id {run_id!r}: matches a Windows reserved device name."
        )
    return run_id


def is_forbidden_link(path: Path) -> bool:
    """检测目标路径是否为符号链接、Windows 目录联接点（junction）或 WSL2 Linux symlink。

    该方法是防止 Windows `Path.resolve()` 漏判容器内悬空 Linux 符号链接的核心原语：
    依次检查 `is_symlink()`、`is_junction()` 与 `os.lstat()` 模式位及重解析点标签，
    且对权限错误或损坏重解析点严格执行 Fail-Closed 抛出 `SandboxPathError`。

    Args:
        path: 待检测的宿主机路径对象。

    Returns:
        路径属于符号链接、junction 或禁止穿越的重解析点时返回 `True`；
        路径不存在或为普通文件/目录时返回 `False`。

    Raises:
        SandboxPathError: `os.lstat` 遭遇除不存在/非目录外的系统异常时 Fail-Closed 抛出。
    """
    try:
        # 1. 标准符号链接检测（对悬空 symlink 同样生效）
        if path.is_symlink():
            return True

        # 2. Python 3.12 Windows NTFS 目录联接点（junction）检测
        is_junction_fn = getattr(path, "is_junction", None)
        if callable(is_junction_fn) and bool(is_junction_fn()):
            return True

        # 3. 底层 lstat 检测：捕获 WSL2/Docker Desktop 的 IO_REPARSE_TAG_LX_SYMLINK 与损坏重解析点
        st = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError as exc:
        raise SandboxPathError(
            f"Failed to inspect path metadata safely for '{path}': {exc}"
        ) from exc

    if stat.S_ISLNK(st.st_mode):
        return True

    # 跨平台安全读取 st_reparse_tag（非 Windows 真实 stat_result 不含该字段，默认为 0）
    reparse_tag = getattr(st, "st_reparse_tag", 0)
    return isinstance(reparse_tag, int) and reparse_tag in _WINDOWS_FORBIDDEN_REPARSE_TAGS


def _ensure_safe_dir(target: Path, *, parents: bool = False) -> None:
    """校验目录非禁止链接且非普通文件后安全创建（幂等）。

    Args:
        target: 待创建或校验的目标目录路径。
        parents: 是否递归创建缺失的父级目录。

    Raises:
        SandboxPathError: 目标为符号链接/重解析点、普通文件或创建失败时抛出。
    """
    if is_forbidden_link(target):
        raise SandboxPathError(f"Sandbox directory must not be a symlink or reparse point: '{target}'.")
    if target.exists() and not target.is_dir():
        raise SandboxPathError(f"Expected directory but found non-directory path: '{target}'.")
    try:
        target.mkdir(parents=parents, exist_ok=True)
    except OSError as exc:
        raise SandboxPathError(f"Failed to create sandbox directory '{target}': {exc}") from exc
    # 创建后二次校验，防止并发竞争将目标替换为符号链接或普通文件
    if is_forbidden_link(target) or not target.is_dir():
        raise SandboxPathError(f"Sandbox directory failed post-creation safety check: '{target}'.")


def ensure_run_dirs(workspace_root: str | Path, run_id: str) -> RunSandboxDirs:
    """创建并校验 `<workspace_root>/<run_id>/{uploads,workspace,outputs}` 三分区宿主机目录。

    Args:
        workspace_root: 宿主机沙箱工作区根路径（相对或绝对路径均可，不能为空）。
        run_id: 当前运行的唯一标识（将经 `validate_run_id` 严格校验）。

    Returns:
        包含规范绝对路径的 `RunSandboxDirs` 对象。

    Raises:
        SandboxPathError: `workspace_root` / `run_id` 非法，或任一目录命中符号链接/普通文件时抛出。
    """
    validated_run_id = validate_run_id(run_id)

    raw_root = str(workspace_root)
    if not raw_root or not raw_root.strip() or "\x00" in raw_root:
        raise SandboxPathError(f"Invalid workspace_root: {workspace_root!r}")

    workspace_root_path = Path(workspace_root)
    _ensure_safe_dir(workspace_root_path, parents=True)
    root_base = workspace_root_path.resolve()

    run_root = root_base / validated_run_id
    _ensure_safe_dir(run_root, parents=False)

    # 依次创建并校验 uploads / workspace / outputs 三个隔离分区
    for zone in SANDBOX_ZONES:
        _ensure_safe_dir(run_root / zone, parents=False)

    return RunSandboxDirs(
        run_id=validated_run_id,
        run_root=run_root,
        uploads_dir=run_root / "uploads",
        workspace_dir=run_root / "workspace",
        outputs_dir=run_root / "outputs",
    )


def resolve_sandbox_path(
    run_root: str | Path,
    rel_path: str,
    *,
    allow_write: bool,
) -> Path:
    """将沙箱相对路径解析为宿主机安全绝对路径，逐级拦截符号链接、越界与只读区写入。

    严格执行 6 步纵深校验流水线：
      1. 原始文本清洗与 POSIX/Windows/UNC 绝对路径及驱动器前缀拦截；
      2. 分段拆解并拒绝任何 `..`、冒号（NTFS ADS）、末尾空白/点与 Windows 保留设备名；
      3. 三分区顶层白名单校验与 `uploads/` 写保护；
      4. 校验宿主机 `run_root` 锚点非禁止链接；
      5. 从锚点起对路径的每一级组件逐级执行 `is_forbidden_link` 检测；
      6. `resolved.is_relative_to(zone_root)` 最终归属边界双重兜底。

    Args:
        run_root: 当前 `run_id` 的宿主机根目录路径（包含三分区子目录）。
        rel_path: 沙箱三分区相对路径（如 `uploads/data.csv`、`workspace/app.py`、`outputs/report.md`）。
        allow_write: 是否为写入操作；为 `True` 时严格禁止访问 `uploads/`。

    Returns:
        已通过全部安全检查的宿主机绝对 `Path` 对象。

    Raises:
        SandboxPathError: 任一安全检查未通过时立即抛出。
    """
    # Step 1: 原始文本清洗与绝对路径 / 驱动器 / UNC 拦截
    if not isinstance(rel_path, str) or not rel_path or not rel_path.strip():
        raise SandboxPathError("Sandbox relative path must be a non-empty string.")
    if "\x00" in rel_path:
        raise SandboxPathError("Sandbox relative path must not contain NUL bytes.")

    normalized = rel_path.replace("\\", "/")
    if (
        normalized.startswith("/")
        or PurePosixPath(normalized).is_absolute()
        or PureWindowsPath(rel_path).is_absolute()
        or PureWindowsPath(rel_path).drive != ""
    ):
        raise SandboxPathError(f"Absolute or drive-qualified path is forbidden: {rel_path!r}")

    # Step 2: 分段拆解与 `..` / 冒号 ADS / 尾部空白点 / Windows 保留名拦截
    parts: list[str] = []
    for seg in normalized.split("/"):
        if seg == "..":
            # 严禁使用 normpath 静默折叠 workspace/../uploads，发现 `..` 立即拦截
            raise SandboxPathError(f"Parent directory traversal ('..') is forbidden: {rel_path!r}")
        if seg in ("", "."):
            continue
        if ":" in seg:
            raise SandboxPathError(
                f"Colon / NTFS alternate data stream is forbidden in segment {seg!r}: {rel_path!r}"
            )
        if seg.endswith((" ", ".")):
            raise SandboxPathError(
                f"Trailing space or dot is forbidden in segment {seg!r}: {rel_path!r}"
            )
        if _is_windows_reserved_name(seg):
            raise SandboxPathError(
                f"Windows reserved device name is forbidden in segment {seg!r}: {rel_path!r}"
            )
        parts.append(seg)

    if not parts:
        raise SandboxPathError(f"Sandbox path resolves to empty components: {rel_path!r}")

    # Step 3: 三分区白名单与 uploads/ 写保护
    zone = parts[0]
    if zone not in SANDBOX_ZONES:
        raise SandboxPathError(
            f"Sandbox path must start with one of {SANDBOX_ZONES}, got {zone!r} in {rel_path!r}."
        )
    if allow_write and zone not in WRITABLE_ZONES:
        raise SandboxPathError("Write access to read-only zone 'uploads' is prohibited.")

    # Step 4: 宿主机锚点校验
    run_root_path = Path(run_root)
    if is_forbidden_link(run_root_path):
        raise SandboxPathError(
            f"Sandbox run root must not be a symlink or reparse point: '{run_root_path}'."
        )
    base_root = run_root_path.resolve()

    # Step 5: 逐级组件符号链接检测（核心防线：首触悬空或嵌套 symlink 即拒绝）
    current = base_root
    for comp in parts:
        current = current / comp
        if is_forbidden_link(current):
            raise SandboxPathError(
                f"Symlink or reparse point is forbidden at component '{comp}' in '{rel_path}'."
            )

    # Step 6: 最终归属边界双重兜底
    zone_root = (base_root / zone).resolve(strict=False)
    resolved = current.resolve(strict=False)
    if not resolved.is_relative_to(zone_root):
        raise SandboxPathError(
            f"Resolved path '{resolved}' escapes sandbox zone '{zone}' for '{rel_path}'."
        )

    return resolved
