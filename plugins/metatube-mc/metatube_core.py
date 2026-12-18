"""Pure conversion and validation; no host imports or filesystem effects."""

import hashlib
import re
import xml.etree.ElementTree as ET
from pathlib import PurePosixPath

MAX_IMAGE_BYTES = 8 * 1024 * 1024
MAX_JSON_BYTES = 2 * 1024 * 1024


def extract_number(name: str) -> str:
    fc2 = re.search(r"(?i)(?<![a-z0-9])FC2[-_ ]*(?:PPV[-_ ]*)?(\d{5,9})(?!\d)", name)
    if fc2:
        return f"FC2-PPV-{fc2[1]}"
    match = re.search(r"(?i)(?<![a-z0-9])([a-z]{2,12})[-_ ](\d{2,7})(?!\d)", name)
    return f"{match[1].upper()}-{match[2]}" if match else ""


def normalize_number(value: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", value.upper())


def exact_candidates(results: list, number: str) -> list[dict]:
    wanted = normalize_number(number)
    if not wanted:
        return []
    return [
        row for row in results
        if isinstance(row, dict)
        and normalize_number(str(row.get("number") or "")) == wanted
        and row.get("provider") and row.get("id")
    ]


def validate_target(library: dict, detail: dict, file_id: int) -> dict:
    if not isinstance(library.get("id"), int) or library["id"] <= 0:
        raise ValueError("无效媒体库")
    if library.get("kind") != "video" or library.get("source") != "local":
        raise ValueError("仅支持其他库（video + local）")
    if detail.get("kind") != "video" or detail.get("source") != "local":
        raise ValueError("目标不是本地来源的视频条目")
    files = [row for row in detail.get("files", []) if row.get("id") == file_id]
    if len(files) != 1:
        raise ValueError("文件不属于所选条目")
    row = files[0]
    if row.get("missing") or row.get("state") != "in_place":
        raise ValueError("文件不在位")
    path = PurePosixPath(row.get("file_path", ""))
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("宿主返回了无效文件路径")
    roots = [PurePosixPath(root) for root in library.get("root_paths", [])]
    if not any(root.is_absolute() and path != root and path.is_relative_to(root) for root in roots):
        raise ValueError("文件路径不在所选库根目录内")
    cloud = row.get("cloud")
    if cloud and not cloud.get("local", True) and cloud.get("state") != "verified":
        raise ValueError("网盘副本尚未核验")
    if path.suffix.lower() in {".nfo", ".jpg", ".png", ".webp"} or not path.suffix:
        raise ValueError("目标不是视频路径")
    return row


def sidecar_paths(video_path: str) -> dict[str, str]:
    path = PurePosixPath(video_path)
    return {
        "nfo": str(path.with_suffix(".nfo")),
        "poster": str(path.with_name(path.stem + "-poster.jpg")),
        "backdrop": str(path.with_name(path.stem + "-fanart.jpg")),
    }


def text(value) -> str:
    if isinstance(value, str):
        return "".join(c for c in value.strip() if c in "\n\r\t" or ord(c) >= 32)
    if isinstance(value, dict):
        return text(value.get("name") or value.get("title"))
    return ""


def make_nfo(info: dict) -> bytes:
    root = ET.Element("movie")

    def add(tag, value):
        value = text(value) if not isinstance(value, (int, float)) else str(value)
        if value:
            ET.SubElement(root, tag).text = value

    title = text(info.get("title"))
    if not title:
        raise ValueError("后端详情没有标题")
    add("title", title)
    add("originaltitle", title)
    add("sorttitle", info.get("number"))
    add("plot", info.get("summary"))
    date = text(info.get("release_date"))[:10]
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        add("premiered", date)
        add("year", date[:4])
    runtime = info.get("runtime")
    if isinstance(runtime, (int, float)) and not isinstance(runtime, bool) and 0 < runtime < 10000:
        add("runtime", int(runtime))
    for genre in info.get("genres") or []:
        add("genre", genre)
    add("studio", info.get("maker"))
    add("director", info.get("director"))
    series = text(info.get("series"))
    if series:
        ET.SubElement(ET.SubElement(root, "set"), "name").text = series
    for actor in info.get("actors") or []:
        name = text(actor)
        if name:
            ET.SubElement(ET.SubElement(root, "actor"), "name").text = name
    # MC ignores this identity for local items; retain provenance for other tools.
    uid = ET.SubElement(root, "uniqueid", type="metatube", default="false")
    uid.text = f"{info.get('provider', '')}:{info.get('id', '')}"
    add("website", info.get("homepage"))
    ET.indent(root, space="  ")
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
