#!/usr/bin/env python3
"""独立确定性打包脚本：将 mc-metatube-library 打包为 .mcplugin 与源码 zip。

输出固定落入本插件目录下的 dist/，绝不污染工作区根目录或其他插件目录。
"""

from __future__ import annotations

import hashlib
import os
import stat
import sys
import zipfile
from pathlib import Path

ZIP_DATE = (2026, 1, 1, 0, 0, 0)
_FILE = 0o100000
_MODE_FILE = _FILE | 0o644
_MODE_EXEC = _FILE | 0o755

ROOT = Path(__file__).resolve().parent
DIST = ROOT / "dist"
PLUGIN_ID = "mc-metatube-library"
VERSION = "0.1.13"

MCPLUGIN_SKIP_DIRS = {"__pycache__", ".git", ".venv", ".pytest_cache", "node_modules", "dist", "tests"}
MCPLUGIN_SKIP_FILES = {".DS_Store", "pack_plugin.py", "DEV_PLAN.md"}

SOURCE_SKIP_DIRS = {"__pycache__", ".git", ".venv", ".pytest_cache", "node_modules", "dist"}


def _mode(path: Path) -> int:
    bits = path.stat().st_mode
    if bits & stat.S_IXUSR:
        return _MODE_EXEC
    return _MODE_FILE


def _collect_files(skip_dirs: set[str], skip_files: set[str]) -> list[Path]:
    collected: list[Path] = []
    for root, dirs, files in os.walk(ROOT):
        root_path = Path(root)
        dirs[:] = sorted(d for d in dirs if d not in skip_dirs and not d.startswith("."))
        for name in sorted(files):
            if name in skip_files or name.endswith((".pyc", ".mcplugin")) or name.startswith("._"):
                continue
            collected.append(root_path / name)
    return sorted(collected, key=lambda p: p.relative_to(ROOT).as_posix())


def _write_zip(output: Path, files: list[Path], *, prefix: str = "") -> tuple[str, int]:
    output.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(output, "w") as archive:
        for path in files:
            rel = path.relative_to(ROOT).as_posix()
            arcname = f"{prefix}{rel}" if prefix else rel
            info = zipfile.ZipInfo(filename=arcname, date_time=ZIP_DATE)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = _mode(path) << 16
            info.flag_bits |= 0x800
            archive.writestr(info, path.read_bytes(), compresslevel=9)
    digest = hashlib.sha256(output.read_bytes()).hexdigest()
    return digest, output.stat().st_size


def main() -> int:
    mcplugin_out = DIST / f"{PLUGIN_ID}-{VERSION}.mcplugin"
    source_out = DIST / f"{PLUGIN_ID}-v{VERSION}-source.zip"

    pkg_files = _collect_files(MCPLUGIN_SKIP_DIRS, MCPLUGIN_SKIP_FILES)
    src_files = _collect_files(SOURCE_SKIP_DIRS, {".DS_Store"})

    pkg_sha, pkg_size = _write_zip(mcplugin_out, pkg_files)
    src_sha, src_size = _write_zip(source_out, src_files, prefix=f"{PLUGIN_ID}/")

    print(f"{mcplugin_out} SHA256 {pkg_sha} SIZE {pkg_size} FILES {len(pkg_files)}")
    print(f"{source_out} SHA256 {src_sha} SIZE {src_size} FILES {len(src_files)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
