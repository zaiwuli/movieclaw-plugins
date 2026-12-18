#!/usr/bin/env python3
"""Extract one version section from plugins/<id>/CHANGELOG.md."""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def extract_notes(plugin_id: str, version: str, root: Path = ROOT) -> str:
    changelog = root / "plugins" / plugin_id / "CHANGELOG.md"
    if not changelog.is_file():
        raise ValueError(f"Missing {changelog}")
    text = changelog.read_text(encoding="utf-8")
    pattern = re.compile(rf"^##[ \t]+\[?v?{re.escape(version)}\]?(?:[ \t]+.*)?$", re.MULTILINE)
    match = pattern.search(text)
    if match is None:
        raise ValueError(f"{changelog}: section for version {version!r} not found")
    rest = text[match.end():]
    end = re.search(r"^#{1,2}[ \t]", rest, re.MULTILINE)
    body = rest[: end.start()] if end else rest
    cleaned = body.strip("\n").rstrip()
    if not cleaned:
        raise ValueError(f"{changelog}: section for version {version!r} is empty")
    return cleaned + "\n"


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("Usage: release_notes.py <plugin_id> <version>", file=sys.stderr)
        return 2
    try:
        sys.stdout.write(extract_notes(argv[0], argv[1]))
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
