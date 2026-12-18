#!/usr/bin/env python3
"""Build a schema-2 MovieClaw plugin catalog (index.json) merging official plugins + this repo's plugins.

Zero external dependencies (Python 3.11+ stdlib only).

Usage:
    python3 scripts/build_index.py --output index.json
    python3 scripts/build_index.py --repo zaiwuli/movieclaw-plugins --output index.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tomllib
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pack import ID_RE, VERSION_RE, load_manifest, validate_store

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPO = "zaiwuli/movieclaw-plugins"
UPSTREAM_INDEX_URL = "https://github.com/movieclaw/movieclaw-plugins/releases/download/catalog/index.json"
TAG_RE = re.compile(rf"^(?P<id>.+)-v(?P<version>{VERSION_RE.pattern[1:-1]})$")
SHA256_RE = re.compile(r"([a-f0-9]{64})", re.IGNORECASE)
USER_AGENT = "zaiwuli-movieclaw-plugins-catalog-builder/1.0"


def _http_get(url: str, *, token: str = "") -> bytes:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/vnd.github+json"}
    if token and "api.github.com" in url:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read()


def _version_sort_key(version: str) -> tuple:
    core, _, pre = version.split("+", 1)[0].partition("-")
    major, minor, patch = (int(p) for p in core.split("."))
    if not pre:
        return (major, minor, patch, 1, ())
    idents = tuple((0, int(p), "") if p.isdigit() else (1, 0, p) for p in pre.split("."))
    return (major, minor, patch, 0, idents)


def _git_show(tag: str, rel_path: str) -> bytes | None:
    proc = subprocess.run(
        ["git", "show", f"{tag}:{rel_path}"],
        cwd=ROOT,
        capture_output=True,
    )
    return proc.stdout if proc.returncode == 0 else None


def _git_has_path(tag: str, rel_path: str) -> bool:
    proc = subprocess.run(
        ["git", "cat-file", "-e", f"{tag}:{rel_path}"],
        cwd=ROOT,
        capture_output=True,
    )
    return proc.returncode == 0


def _extract_changelog_notes(text: str, version: str) -> str:
    pattern = re.compile(rf"^##[ \t]+\[?v?{re.escape(version)}\]?(?:[ \t]+.*)?$", re.MULTILINE)
    m = pattern.search(text)
    if not m:
        return ""
    rest = text[m.end():]
    end = re.search(r"^#{1,2}[ \t]", rest, re.MULTILINE)
    body = rest[: end.start()] if end else rest
    cleaned = body.strip("\n").rstrip()
    return (cleaned + "\n") if cleaned else ""


def _permissions_from_toml(data: dict[str, Any]) -> dict[str, Any]:
    raw = data.get("permissions") or {}
    paths = [
        {"path": str(item.get("path", "")), "mode": str(item.get("mode", "read"))}
        for item in (raw.get("paths") or [])
        if isinstance(item, dict)
    ]
    return {
        "operations": list(raw.get("operations") or []),
        "paths": paths,
        "network": bool(raw.get("network", False)),
        "callbacks": list(raw.get("callbacks") or []),
        "events": list(raw.get("events") or []),
    }


def _fetch_upstream_plugins(url: str) -> list[dict[str, Any]]:
    try:
        raw = _http_get(url)
        data = json.loads(raw.decode("utf-8"))
        plugins = data.get("plugins")
        return plugins if isinstance(plugins, list) else []
    except Exception as exc:
        print(f"warning: failed to fetch upstream catalog from {url}: {exc}", file=sys.stderr)
        return []


def _fetch_repo_releases(repo: str, token: str) -> list[dict[str, Any]]:
    releases: list[dict[str, Any]] = []
    page = 1
    while page <= 10:
        url = f"https://api.github.com/repos/{repo}/releases?per_page=100&page={page}"
        try:
            batch = json.loads(_http_get(url, token=token).decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return []
            raise
        if not isinstance(batch, list) or not batch:
            break
        releases.extend(batch)
        if len(batch) < 100:
            break
        page += 1
    return releases


def _resolve_sha256(mcplugin_asset: dict[str, Any], sha_asset: dict[str, Any] | None) -> str:
    if sha_asset and sha_asset.get("browser_download_url"):
        try:
            txt = _http_get(sha_asset["browser_download_url"]).decode("utf-8", errors="replace")
            m = SHA256_RE.search(txt)
            if m:
                return m.group(1).lower()
        except Exception:
            pass
    blob = _http_get(mcplugin_asset["browser_download_url"])
    return hashlib.sha256(blob).hexdigest()


def build_local_plugins(repo: str, token: str) -> list[dict[str, Any]]:
    plugins_root = ROOT / "plugins"
    if not plugins_root.is_dir():
        return []

    releases = _fetch_repo_releases(repo, token)
    by_plugin: dict[str, list[tuple[str, str, dict[str, Any]]]] = {}
    for rel in releases:
        if rel.get("draft"):
            continue
        tag = str(rel.get("tag_name") or "")
        m = TAG_RE.fullmatch(tag)
        if not m or not ID_RE.fullmatch(m.group("id")):
            continue
        pid, ver = m.group("id"), m.group("version")
        by_plugin.setdefault(pid, []).append((tag, ver, rel))

    entries: list[dict[str, Any]] = []
    for manifest_path in sorted(plugins_root.glob("*/movieclaw-plugin.toml")):
        pdir = manifest_path.parent
        pid = pdir.name
        if pid not in by_plugin:
            continue
        manifest_main = load_manifest(pdir)
        store = validate_store(pdir)
        versions: list[dict[str, Any]] = []
        total_downloads = 0

        for tag, ver, rel in by_plugin[pid]:
            assets = rel.get("assets") or []
            expected_name = f"{pid}-{ver}.mcplugin"
            pkg_asset = next((a for a in assets if a.get("name") == expected_name), None)
            if not pkg_asset:
                continue
            sha_asset = next((a for a in assets if a.get("name") == f"{expected_name}.sha256"), None)
            sha256 = _resolve_sha256(pkg_asset, sha_asset)
            size = int(pkg_asset.get("size") or 0)
            total_downloads += int(pkg_asset.get("download_count") or 0)

            toml_bytes = _git_show(tag, f"plugins/{pid}/movieclaw-plugin.toml")
            if toml_bytes is None:
                toml_bytes = (pdir / "movieclaw-plugin.toml").read_bytes()
            toml_data = tomllib.loads(toml_bytes.decode("utf-8"))
            ptbl = toml_data.get("plugin") or {}

            readme_bytes = _git_show(tag, f"plugins/{pid}/README.md")
            if readme_bytes is None and (pdir / "README.md").is_file():
                readme_bytes = (pdir / "README.md").read_bytes()
            readme_obj = None
            if readme_bytes is not None:
                readme_obj = {
                    "url": f"https://raw.githubusercontent.com/{repo}/{tag}/plugins/{pid}/README.md",
                    "sha256": hashlib.sha256(readme_bytes).hexdigest(),
                    "size": len(readme_bytes),
                }

            changelog_bytes = _git_show(tag, f"plugins/{pid}/CHANGELOG.md")
            if changelog_bytes is None and (pdir / "CHANGELOG.md").is_file():
                changelog_bytes = (pdir / "CHANGELOG.md").read_bytes()
            notes = ""
            if changelog_bytes is not None:
                notes = _extract_changelog_notes(changelog_bytes.decode("utf-8", errors="replace"), ver)
            if not notes:
                notes = str(rel.get("body") or "")

            has_web = _git_has_path(tag, f"plugins/{pid}/web/index.html") or (pdir / "web/index.html").is_file()
            platforms = list(ptbl.get("platforms") or []) or ["any"]
            released_at = str(rel.get("published_at") or rel.get("created_at") or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"))

            versions.append({
                "version": ver,
                "prerelease": "-" in ver.split("+", 1)[0],
                "released_at": released_at,
                "yanked": (store.get("yanked") or {}).get(ver),
                "notes": notes,
                "changelog_url": f"https://github.com/{repo}/releases/tag/{tag}",
                "source_url": f"https://github.com/{repo}/tree/{tag}/plugins/{pid}",
                "readme": readme_obj,
                "runtime": str(ptbl.get("runtime") or "process"),
                "sdk": str(ptbl.get("sdk") or "^1.0"),
                "requires": dict(toml_data.get("requires") or {}),
                "platforms": platforms,
                "permissions": _permissions_from_toml(toml_data),
                "web": has_web,
                "dependencies": None,
                "artifacts": [
                    {
                        "platform": "any",
                        "filename": expected_name,
                        "url": f"https://github.com/{repo}/releases/download/{tag}/{expected_name}",
                        "sha256": sha256,
                        "size": size,
                    }
                ],
            })

        if not versions:
            continue

        versions.sort(key=lambda v: _version_sort_key(v["version"]), reverse=True)
        active = [v for v in versions if not v["yanked"]]
        stable = [v for v in active if not v["prerelease"]]
        latest = (active[0] if active else versions[0])["version"]
        latest_stable = stable[0]["version"] if stable else None

        icon_obj = None
        icon_rel = store.get("icon")
        if isinstance(icon_rel, str) and icon_rel.strip():
            icon_path = pdir / icon_rel.strip()
            if icon_path.is_file():
                icon_bytes = icon_path.read_bytes()
                icon_obj = {
                    "url": f"https://raw.githubusercontent.com/{repo}/main/plugins/{pid}/{icon_rel.strip()}",
                    "sha256": hashlib.sha256(icon_bytes).hexdigest(),
                    "size": len(icon_bytes),
                }

        entries.append({
            "id": pid,
            "name": str(manifest_main.get("title") or pid),
            "summary": store["summary"].strip(),
            "description": str(manifest_main.get("description") or store["summary"]).strip(),
            "category": store.get("category") or "tools",
            "author": {
                "name": store["author"],
                "url": store.get("author_url") or f"https://github.com/{repo.split('/')[0]}",
            },
            "homepage": store.get("homepage") or f"https://github.com/{repo}/tree/main/plugins/{pid}",
            "repository": f"https://github.com/{repo}/tree/main/plugins/{pid}",
            "license": store["license"],
            "origin": store.get("origin") or "community",
            "icon": icon_obj,
            "screenshots": [],
            "deprecated": store.get("deprecated"),
            "feedback_url": store.get("issues_url") or f"https://github.com/{repo}/issues/new",
            "downloads": total_downloads,
            "latest": latest,
            "latest_stable": latest_stable,
            "versions": versions,
        })

    return entries


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Build merged schema-2 MovieClaw plugin index.json.")
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY") or DEFAULT_REPO)
    parser.add_argument("--upstream", default=UPSTREAM_INDEX_URL)
    parser.add_argument("--no-upstream", action="store_true", help="Do not merge official upstream plugins")
    parser.add_argument("--output", type=Path, default=ROOT / "index.json")
    args = parser.parse_args(argv)

    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""
    upstream_plugins = [] if args.no_upstream else _fetch_upstream_plugins(args.upstream)
    local_plugins = build_local_plugins(args.repo, token)

    merged_by_id: dict[str, dict[str, Any]] = {}
    for item in upstream_plugins:
        if isinstance(item, dict) and item.get("id"):
            merged_by_id[str(item["id"])] = item
    for item in local_plugins:
        merged_by_id[str(item["id"])] = item

    merged = sorted(merged_by_id.values(), key=lambda x: str(x["id"]))
    catalog = {
        "schema": 2,
        "generated_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "signed": False,
        "repository": f"https://github.com/{args.repo}",
        "plugins": merged,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(catalog, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        f"Built {args.output}: {len(merged)} plugins "
        f"({len(local_plugins)} local + {len(upstream_plugins)} upstream)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
