#!/usr/bin/env python3
"""Deterministic .mcplugin packer for MovieClaw plugins.

Usage:
    python3 scripts/pack.py plugins/<id>
    python3 scripts/pack.py plugins/<id> --output dist/<id>-<version>.mcplugin
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import sys
import tomllib
import zipfile
from pathlib import Path

ID_RE = re.compile(r"^[a-z][a-z0-9-]{1,38}[a-z0-9]$")
VERSION_RE = re.compile(r"^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$")
CATEGORIES = ("storage", "downloader", "messaging", "sites", "library", "tools")
ZIP_DATE = (2026, 1, 1, 0, 0, 0)

_SKIP_DIRS = {"__pycache__", ".git", ".venv", "node_modules"}
_MODE_FILE = 0o100644
_MODE_EXEC = 0o100755


def load_manifest(plugin_dir: Path) -> dict:
    manifest = plugin_dir / "movieclaw-plugin.toml"
    if not manifest.is_file():
        raise ValueError(f"Missing {manifest}")
    data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    plugin = data.get("plugin")
    if not isinstance(plugin, dict):
        raise ValueError(f"{manifest}: missing [plugin] table")
    for field in ("id", "title", "version"):
        if not isinstance(plugin.get(field), str) or not plugin[field].strip():
            raise ValueError(f"{manifest}: [plugin].{field} is required")
    if not ID_RE.fullmatch(plugin["id"]):
        raise ValueError(f"{manifest}: invalid plugin id {plugin['id']!r}")
    if not VERSION_RE.fullmatch(plugin["version"]):
        raise ValueError(f"{manifest}: invalid version {plugin['version']!r}")
    return plugin


def validate_store(plugin_dir: Path) -> dict:
    store_path = plugin_dir / "store.json"
    if not store_path.is_file():
        raise ValueError(f"Missing {store_path}")
    data = json.loads(store_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{store_path}: must be a JSON object")
    for field in ("author", "license", "origin", "summary"):
        if not isinstance(data.get(field), str) or not data[field].strip():
            raise ValueError(f"{store_path}: {field!r} must be a non-empty string")
    if len(data["summary"].strip()) > 60:
        raise ValueError(f"{store_path}: summary must be <= 60 chars")
    cat = data.get("category")
    if cat is not None and cat not in CATEGORIES:
        raise ValueError(f"{store_path}: category must be one of {CATEGORIES}")
    return data


def collect_files(plugin_dir: Path) -> list[Path]:
    root = plugin_dir.resolve()
    files: list[Path] = []
    for cur, dirs, names in os.walk(root):
        dirs[:] = sorted(d for d in dirs if d not in _SKIP_DIRS and not d.startswith("."))
        for name in sorted(names):
            if name.endswith((".pyc", ".mcplugin")) or name == ".DS_Store" or name.startswith("._"):
                continue
            p = Path(cur) / name
            if p.is_symlink():
                raise ValueError(f"Symlinks are not allowed: {p.relative_to(root).as_posix()}")
            files.append(p)
    files.sort(key=lambda p: p.relative_to(root).as_posix())
    return files


def pack(plugin_dir: Path, output: Path) -> tuple[str, int]:
    load_manifest(plugin_dir)
    root = plugin_dir.resolve()
    out = output.resolve()
    if out == root or root in out.parents:
        raise ValueError("--output must not be inside the plugin directory")
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, "w") as zf:
        for path in collect_files(root):
            rel = path.relative_to(root).as_posix()
            info = zipfile.ZipInfo(filename=rel, date_time=ZIP_DATE)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            mode = _MODE_EXEC if (path.stat().st_mode & stat.S_IXUSR) else _MODE_FILE
            info.external_attr = mode << 16
            info.flag_bits |= 0x800
            zf.writestr(info, path.read_bytes(), compresslevel=9)
    digest = hashlib.sha256(out.read_bytes()).hexdigest()
    return digest, out.stat().st_size


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Pack a MovieClaw plugin deterministically.")
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        plugin = load_manifest(args.directory)
        out = args.output or Path(f"{plugin['id']}-{plugin['version']}.mcplugin")
        sha, size = pack(args.directory, out)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"{out.name} SHA256 {sha} SIZE {size}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
