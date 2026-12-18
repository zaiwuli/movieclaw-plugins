"""NAS Docker 降权沙箱零直接磁盘 I/O 防回归测试。

1. AST 静态扫描：强制断言 `mc_metatube_library/*.py` 绝不调用直接磁盘 I/O
   （Path.mkdir / write_bytes / read_bytes / write_text / read_text / glob / rglob /
   unlink / is_file / is_dir / os.replace / os.makedirs / os.unlink / os.listdir /
   builtin open 等；Pillow 内存流 `Image.open(BytesIO(...))` 与 `PLUGIN_FILES` IPC 除外）。
2. 降权权限隔离模拟：将私有根目录设为只读 `0o555`（直接 Path.mkdir / write_bytes 必抛
   PermissionError），验证 `PrivateImageCache` 初始化、保存 v1、覆盖保存 v2 自动清理 v1、
   读取与 exists 全程通过 `PLUGIN_FILES` 代理完成且零异常。
"""

from __future__ import annotations

import ast
import os
import stat
from pathlib import Path
from typing import Any, List

import pytest

from mc_metatube_library.images import PrivateImageCache

FORBIDDEN_OS_FUNCS = frozenset(
    {
        "replace",
        "makedirs",
        "mkdir",
        "unlink",
        "remove",
        "rmdir",
        "rename",
        "listdir",
        "scandir",
        "walk",
        "stat",
    }
)

FORBIDDEN_PATH_METHODS = frozenset(
    {
        "mkdir",
        "write_bytes",
        "read_bytes",
        "write_text",
        "read_text",
        "glob",
        "rglob",
        "unlink",
        "rmdir",
        "is_file",
        "is_dir",
        "touch",
    }
)


def test_zero_direct_filesystem_io_in_plugin_package() -> None:
    pkg_dir = Path(__file__).resolve().parent.parent / "mc_metatube_library"
    violations: List[str] = []

    for py_file in sorted(pkg_dir.glob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue

            # 禁止裸 builtin open(...)
            if isinstance(node.func, ast.Name) and node.func.id == "open":
                violations.append(f"{py_file.name}:{node.lineno}: 禁止直接调用 open()")
                continue

            if not isinstance(node.func, ast.Attribute):
                continue

            attr = node.func.attr
            expr = ast.unparse(node.func)

            # 禁止 os.<fs_op>(...)
            if isinstance(node.func.value, ast.Name) and node.func.value.id == "os" and attr in FORBIDDEN_OS_FUNCS:
                violations.append(f"{py_file.name}:{node.lineno}: 禁止直接调用 {expr}()")
                continue

            # 禁止 pathlib 风格直接磁盘方法（排除自家 PLUGIN_FILES 适配器/缓存方法）
            if attr in FORBIDDEN_PATH_METHODS:
                if expr.startswith(("self.adapter.", "self.files.", "self._files.", "self.image_cache.", "engine.image_cache.")):
                    continue
                if py_file.name == "mc_adapter.py" and expr in ("self.read_bytes", "self.write_bytes"):
                    continue
                violations.append(f"{py_file.name}:{node.lineno}: 禁止直接磁盘 I/O {expr}()")
                continue

            # 检查 .open(...)：仅允许 Pillow Image.open(...) 或 PLUGIN_FILES .open(...)
            if attr == "open":
                if not expr.startswith(("Image.", "self.files.", "self._files.", "files.")):
                    violations.append(f"{py_file.name}:{node.lineno}: 禁止非 PLUGIN_FILES 的 {expr}()")

    assert not violations, "检测到违反 NAS Docker 降权规范的直接磁盘 I/O:\n" + "\n".join(violations)


class PrivilegedHostPluginFiles:
    """模拟 MovieClaw 宿主提权侧的 PLUGIN_FILES 代理。

    子进程面对的私有目录处于 `0o555` 只读锁定状态（模拟降权 UID 无写权限）；
    宿主侧在执行 IPC 写操作时临时以宿主权限放行并立刻恢复 `0o555`，验证整个
    `PrivateImageCache` 生命周期完全不依赖插件子进程的直接写权限。
    """

    def __init__(self, locked_private_root: Path) -> None:
        self._root = locked_private_root
        self.ipc_calls: List[str] = []

    def path(self, alias: str, *parts: str) -> str:
        assert alias == "plugin"
        return str(self._root.joinpath(*parts))

    def _unlock_tree(self) -> None:
        for p in [self._root, *self._root.rglob("*")]:
            if p.is_dir():
                os.chmod(p, 0o755)

    def _lock_tree(self) -> None:
        dirs = sorted([self._root, *(p for p in self._root.rglob("*") if p.is_dir())], reverse=True)
        for d in dirs:
            os.chmod(d, 0o555)

    async def makedirs(self, path: str) -> None:
        self.ipc_calls.append(f"makedirs:{path}")
        self._unlock_tree()
        try:
            Path(path).mkdir(parents=True, exist_ok=True)
        finally:
            self._lock_tree()

    async def open(self, path: str, mode: str = "rb") -> Any:
        self.ipc_calls.append(f"open:{mode}:{path}")
        if any(m in mode for m in ("w", "a", "x", "+")):
            self._unlock_tree()
            try:
                fh = open(path, mode)
            finally:
                # 句柄已由宿主打开递送 FD，立即恢复目录 0o555 只读状态（还原 Unix FD passing 语义）
                self._lock_tree()
            return fh
        return open(path, mode)

    async def rename(self, src: str, dst: str) -> None:
        self.ipc_calls.append(f"rename:{src}->{dst}")
        self._unlock_tree()
        try:
            os.replace(src, dst)
        finally:
            self._lock_tree()

    async def listdir(self, path: str) -> List[str]:
        self.ipc_calls.append(f"listdir:{path}")
        return sorted(os.listdir(path))

    async def remove(self, path: str) -> None:
        self.ipc_calls.append(f"remove:{path}")
        self._unlock_tree()
        try:
            Path(path).unlink()
        finally:
            self._lock_tree()

    async def exists(self, path: str) -> bool:
        self.ipc_calls.append(f"exists:{path}")
        return Path(path).exists()


@pytest.mark.asyncio
async def test_private_image_cache_under_readonly_0555_sandbox(tmp_path: Path) -> None:
    private_root = tmp_path / "mc-metatube-library"
    private_root.mkdir(parents=True, exist_ok=True)
    os.chmod(private_root, 0o555)

    try:
        # 确认在 Linux/WSL2 下直接 Path.mkdir 确实会触发 PermissionError（模拟 NAS Docker 降权）
        if os.name == "posix" and os.geteuid() != 0:
            with pytest.raises(PermissionError):
                (private_root / "images").mkdir(parents=True, exist_ok=True)
            with pytest.raises(PermissionError):
                (private_root / "direct.tmp").write_bytes(b"fail")

        host_files = PrivilegedHostPluginFiles(private_root)

        # 1. 初始化不做任何同步磁盘 I/O，绝不在 apply(ctx) 崩溃
        cache = PrivateImageCache(host_files)
        assert host_files.ipc_calls == []
        assert await cache.exists("SSIS-001", "poster", 1) is False
        assert await cache.read("SSIS-001", "poster", 1) is None

        # 2. 保存 v1 海报（经 PLUGIN_FILES makedirs + open(wb) + rename）
        saved_v1 = await cache.save("SSIS-001", "poster", 1, b"\xff\xd8\xffV1DATA")
        assert saved_v1.endswith("SSIS-001_poster_v1.jpg")
        assert await cache.exists("SSIS-001", "poster", 1) is True
        assert await cache.read("SSIS-001", "poster", 1) == b"\xff\xd8\xffV1DATA"

        # 3. 覆盖保存 v2，验证旧版 v1 自动被 PLUGIN_FILES remove 清理
        saved_v2 = await cache.save("SSIS-001", "poster", 2, b"\xff\xd8\xffV2DATA")
        assert saved_v2.endswith("SSIS-001_poster_v2.jpg")
        assert await cache.exists("SSIS-001", "poster", 2) is True
        assert await cache.exists("SSIS-001", "poster", 1) is False
        assert await cache.read("SSIS-001", "poster", 2) == b"\xff\xd8\xffV2DATA"
        assert any(c.startswith("remove:") and c.endswith("SSIS-001_poster_v1.jpg") for c in host_files.ipc_calls)
    finally:
        # 恢复权限便于 pytest tmp_path 清理
        for d in [private_root, *(p for p in private_root.rglob("*") if p.is_dir())]:
            os.chmod(d, stat.S_IRWXU)
