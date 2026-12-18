"""MDCx / JavSP 旧 NFO 兼容读取与 MovieClaw 0.53.0 原生 video 库标准 NFO 写出。

写出字段严格对齐 MovieClaw `services/library/nfo.py:read_local_sidecar` (L613-663)：
- <title>, <sorttitle>, <originaltitle>, <num>
- <plot>, <year>, <premiered>, <releasedate>, <runtime>
- <rating>, <ratings><rating name="metatube" max="10" default="true"><value>
- <genre>, <tag>, <studio>, <maker>, <label>, <director>
- <set><name>...</name></set>
- <actor><name>...</name><role>...</role><thumb>...</thumb></actor>
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Optional
from xml.sax.saxutils import escape

from .parser import normalize_manual_code

_ROOT_SLICE_RE = re.compile(r"<([A-Za-z_][\w:-]*)\b[^>]*>[\s\S]*?</\1>")


def _parse_xml_tolerant(text: str) -> Optional[ET.Element]:
    clean = (text or "").lstrip("\ufeff \n\r\t")
    if not clean:
        return None
    try:
        return ET.fromstring(clean)
    except ET.ParseError:
        pass
    m = _ROOT_SLICE_RE.search(clean)
    if not m:
        return None
    try:
        return ET.fromstring(m.group(0))
    except ET.ParseError:
        return None


def _first_text(root: ET.Element, *tags: str) -> Optional[str]:
    for tag in tags:
        val = root.findtext(tag)
        if val and val.strip():
            return val.strip()
    return None


def _all_texts(root: ET.Element, tag: str) -> List[str]:
    out: List[str] = []
    seen = set()
    for node in root.findall(tag):
        txt = (node.text or "").strip()
        if txt and txt not in seen:
            seen.add(txt)
            out.append(txt)
    return out


def _to_int(raw: Optional[str]) -> Optional[int]:
    if not raw:
        return None
    m = re.search(r"(\d+)", raw.strip())
    if not m:
        return None
    val = int(m.group(1))
    return val if val > 0 else None


def _to_rating(root: ET.Element) -> Optional[float]:
    candidates: List[Optional[str]] = []
    for node in root.findall("./ratings/rating"):
        candidates.append(node.findtext("value"))
    candidates.append(root.findtext("rating"))
    for raw in candidates:
        if not raw:
            continue
        try:
            v = float(raw.strip().replace(",", "."))
        except ValueError:
            continue
        if 0 < v <= 10:
            return round(v, 1)
    return None


def _parse_set_name(root: ET.Element) -> Optional[str]:
    set_el = root.find("set")
    if set_el is not None:
        nested = (set_el.findtext("name") or "").strip()
        if nested:
            return nested
        direct = (set_el.text or "").strip()
        if direct:
            return direct
    return _first_text(root, "series")


def _normalize_iso_date(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    m = re.search(r"(\d{4})[-/\.](\d{1,2})[-/\.](\d{1,2})", raw.strip())
    if not m:
        return None
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if 1900 <= y <= 2100 and 1 <= mo <= 12 and 1 <= d <= 31:
        return f"{y:04d}-{mo:02d}-{d:02d}"
    return None


def parse_nfo(xml_text: str) -> Optional[Dict[str, Any]]:
    """兼容解析 MDCx / JavSP / Kodi / MovieClaw 导出的 NFO 文件。"""
    root = _parse_xml_tolerant(xml_text)
    if root is None:
        return None

    title = _first_text(root, "title", "localtitle", "name")
    orig_title = _first_text(root, "originaltitle", "origtitle")
    sort_title = _first_text(root, "sorttitle")
    raw_num = _first_text(root, "num", "id")
    if not raw_num:
        for uid in root.findall("uniqueid"):
            if (uid.text or "").strip():
                raw_num = uid.text.strip()
                break
    code = normalize_manual_code(raw_num) if raw_num else None

    plot = _first_text(root, "plot", "outline")
    release_date = _normalize_iso_date(
        _first_text(root, "premiered", "releasedate", "release", "aired")
    )
    year = _to_int(_first_text(root, "year"))
    if year is None and release_date:
        year = int(release_date[:4])
    runtime_min = _to_int(_first_text(root, "runtime"))
    rating = _to_rating(root)
    studio = _first_text(root, "studio", "maker")
    maker = _first_text(root, "maker", "studio")
    label = _first_text(root, "label")
    director = _first_text(root, "director")
    series = _parse_set_name(root)

    genres = _all_texts(root, "genre")
    tags = _all_texts(root, "tag")
    merged_genres = list(genres)
    for t in tags:
        if t not in merged_genres:
            merged_genres.append(t)

    actors: List[Dict[str, Any]] = []
    seen_actors = set()
    for actor_el in root.findall("actor"):
        name = (actor_el.findtext("name") or "").strip()
        if not name or name in seen_actors:
            continue
        seen_actors.add(name)
        role = (actor_el.findtext("role") or "").strip() or None
        thumb = (actor_el.findtext("thumb") or "").strip() or None
        if thumb and not thumb.lower().startswith(("http://", "https://")):
            thumb = None
        actors.append({"name": name, "role": role, "thumb": thumb})

    if not title and not code and not plot and not actors:
        return None

    return {
        "code": code,
        "title": title or code or "",
        "sort_title": sort_title or "",
        "orig_title": orig_title or title or "",
        "plot": plot or "",
        "release_date": release_date,
        "year": year,
        "runtime_min": runtime_min,
        "rating": rating,
        "studio": studio or "",
        "maker": maker or studio or "",
        "label": label or "",
        "director": director or "",
        "series": series or "",
        "genres": merged_genres,
        "actors": actors,
        "poster_url": _first_text(root, "poster", "cover", "thumb") or "",
        "fanart_url": _first_text(root, "fanart") or "",
    }


def render_nfo(work: Dict[str, Any], *, part_index: Optional[int] = None) -> str:
    """按 MovieClaw 0.53.0 `read_local_sidecar` 规范生成标准 UTF-8 NFO XML。"""
    code = str(work.get("code") or "").strip()
    base_title = str(work.get("title") or code or "未命名视频").strip()
    if code and not base_title.upper().startswith(code.upper()):
        display_title = f"{code} {base_title}"
    else:
        display_title = base_title
    if part_index is not None and part_index >= 1:
        part_tag = f"[CD{part_index}]"
        if part_tag not in display_title:
            display_title = f"{display_title} {part_tag}"

    sort_title = str(work.get("sort_title") or code or display_title).strip()
    orig_title = str(work.get("orig_title") or base_title).strip()
    plot = str(work.get("plot") or "").strip()
    release_date = _normalize_iso_date(work.get("release_date"))
    year = work.get("year")
    if not year and release_date:
        year = int(release_date[:4])
    runtime_min = work.get("runtime_min")
    rating = work.get("rating")
    studio = str(work.get("studio") or work.get("maker") or "").strip()
    maker = str(work.get("maker") or studio).strip()
    label = str(work.get("label") or "").strip()
    director = str(work.get("director") or "").strip()
    series = str(work.get("series") or "").strip()
    genres = [str(g).strip() for g in (work.get("genres") or []) if str(g).strip()]
    actors = work.get("actors") or []

    lines: List[str] = [
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
        "<movie>",
        f"  <title>{escape(display_title)}</title>",
        f"  <sorttitle>{escape(sort_title)}</sorttitle>",
        f"  <originaltitle>{escape(orig_title)}</originaltitle>",
    ]
    if code:
        lines.append(f"  <num>{escape(code)}</num>")
    if plot:
        lines.append(f"  <plot>{escape(plot)}</plot>")
        lines.append(f"  <outline>{escape(plot)}</outline>")
    if year:
        lines.append(f"  <year>{int(year)}</year>")
    if release_date:
        lines.append(f"  <premiered>{escape(release_date)}</premiered>")
        lines.append(f"  <releasedate>{escape(release_date)}</releasedate>")
    if runtime_min:
        try:
            rt = int(runtime_min)
            if rt > 0:
                lines.append(f"  <runtime>{rt}</runtime>")
        except (TypeError, ValueError):
            pass
    if rating is not None:
        try:
            rv = round(float(rating), 1)
            if 0 < rv <= 10:
                lines.append(f"  <rating>{rv:.1f}</rating>")
                lines.append("  <ratings>")
                lines.append('    <rating name="metatube" max="10" default="true">')
                lines.append(f"      <value>{rv:.1f}</value>")
                lines.append("    </rating>")
                lines.append("  </ratings>")
        except (TypeError, ValueError):
            pass
    if studio:
        lines.append(f"  <studio>{escape(studio)}</studio>")
    if maker and maker != studio:
        lines.append(f"  <maker>{escape(maker)}</maker>")
    if label:
        lines.append(f"  <label>{escape(label)}</label>")
    if director:
        lines.append(f"  <director>{escape(director)}</director>")
    if series:
        lines.append("  <set>")
        lines.append(f"    <name>{escape(series)}</name>")
        lines.append("  </set>")

    seen_g = set()
    for g in genres:
        if g in seen_g:
            continue
        seen_g.add(g)
        lines.append(f"  <genre>{escape(g)}</genre>")

    for actor in actors:
        if isinstance(actor, dict):
            name = str(actor.get("name") or "").strip()
            role = str(actor.get("role") or "").strip()
            thumb = str(actor.get("thumb") or "").strip()
        else:
            name = str(actor or "").strip()
            role = ""
            thumb = ""
        if not name:
            continue
        lines.append("  <actor>")
        lines.append(f"    <name>{escape(name)}</name>")
        if role:
            lines.append(f"    <role>{escape(role)}</role>")
        if thumb.lower().startswith(("http://", "https://")):
            lines.append(f"    <thumb>{escape(thumb)}</thumb>")
        lines.append("  </actor>")

    lines.append("</movie>")
    return "\n".join(lines) + "\n"
