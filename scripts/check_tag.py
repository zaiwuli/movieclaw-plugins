#!/usr/bin/env python3
"""Validate TAG (<id>-v<version>) against plugins/<id>/movieclaw-plugin.toml and CHANGELOG.md."""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

from pack import ID_RE, VERSION_RE, load_manifest, validate_store
from release_notes import extract_notes

ROOT = Path(__file__).resolve().parents[1]
TAG_RE = re.compile(rf"^(?P<id>.+)-v(?P<version>{VERSION_RE.pattern[1:-1]})$")


def emit(key: str, value: str) -> None:
    print(f"{key}={value}")
    gh_out = os.environ.get("GITHUB_OUTPUT")
    if gh_out:
        with open(gh_out, "a", encoding="utf-8") as fh:
            fh.write(f"{key}={value}\n")


def main() -> int:
    tag = os.environ.get("TAG", "").strip()
    try:
        m = TAG_RE.fullmatch(tag)
        if not m or not ID_RE.fullmatch(m.group("id")):
            raise ValueError(f"Invalid tag {tag!r}; expected <id>-v<version>")
        plugin_id, version = m.group("id"), m.group("version")
        plugin_dir = ROOT / "plugins" / plugin_id
        manifest = load_manifest(plugin_dir)
        validate_store(plugin_dir)
        if manifest["id"] != plugin_id:
            raise ValueError(f"Manifest id {manifest['id']!r} != tag id {plugin_id!r}")
        if manifest["version"] != version:
            raise ValueError(f"Manifest version {manifest['version']!r} != tag version {version!r}")
        extract_notes(plugin_id, version, ROOT)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    emit("id", plugin_id)
    emit("version", version)
    return 0


if __name__ == "__main__":
    sys.exit(main())
