"""Upstream resource discovery (PanSou + TG public channels + 115 share/snap pre-check),
unified title cleaning, anime/live-action 4-defense anti-mismatch filtering,
quality scoring, and media file parsing / clean naming.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import html
import posixpath
import re
import time
import unicodedata
from dataclasses import dataclass, field
from typing import Any, Iterable
from urllib.parse import parse_qs, quote, unquote, urlparse

import httpx


class ProviderError(Exception):
    """Only safe local messages, never upstream data."""


VIDEO_EXTS = {".mkv", ".mp4", ".avi", ".mov", ".ts", ".m2ts", ".flv", ".wmv", ".webm", ".rmvb"}
SUBTITLE_EXTS = {".srt", ".ass", ".ssa", ".vtt", ".sub", ".sup"}
ARCHIVE_EXTS = {".zip", ".7z", ".rar", ".tar", ".gz", ".iso", ".exe", ".apk", ".dmg"}

AD_KEYWORDS = (
    "样片", "预告", "花絮", "宣传", "广告", "推广", "扫码", "加群", "公众号", "防失联", "免费看",
    "sample", "trailer", "teaser", "preview", "promo", "ncop", "nced",
)

MIN_TV_BYTES = 80 * 1024 * 1024      # 80 MB
MIN_MOVIE_BYTES = 300 * 1024 * 1024  # 300 MB

# Link extraction patterns (support ?password=... AND #pwd fragment)
RE_115_SHARE = re.compile(
    r"https?://(?:[\w-]+\.)?(?:115\.com|115cdn\.com|anxia\.com)/s/([A-Za-z0-9]+)(?:\?[^\s<>\"'\]）)》#]*)?(?:#[A-Za-z0-9]{4,8})?",
    re.I,
)
RE_PWD = re.compile(
    r"(?:提取码|访问码|密码|口令|pwd|password|receive_code|access_code|code)\s*(?:[:：=]|是|为)?\s*([A-Za-z0-9]{4})\b",
    re.I,
)
RE_MAGNET = re.compile(r"magnet:\?xt=urn:btih:[A-Za-z0-9]{32,40}[^\s<>\"'\]）)》]*", re.I)
RE_ED2K = re.compile(r"ed2k://\|file\|[^|\r\n<>\"']+\|\d+\|[A-Fa-f0-9]{32}\|(?:[^|\r\n<>\"']*\|)?/", re.I)

# Season / episode regexes (ordered from most specific to fallback)
RE_SXXEXX = re.compile(r"[Ss](\d{1,2})\s*[-_. ]?[Ee][Pp]?(\d{1,4})(?!\d)")
RE_CN_SE = re.compile(r"第\s*(\d{1,2})\s*季.*?第\s*(\d{1,4})\s*[集话話期]")
RE_CN_EP = re.compile(r"第\s*(\d{1,4})\s*[集话話期]")
RE_EP_ONLY = re.compile(r"(?:^|[\s._\-\[\(])[Ee][Pp]?(\d{1,4})(?:[\s._\-\]\)]|$)")
RE_BRACKET_EP = re.compile(r"[\[\(【](\d{1,3})[\]\)】]")
RE_SEASON_DIR = re.compile(r"(?:[Ss]eason\s*|[Ss]|第\s*)(\d{1,2})(?:\s*季)?(?:$|[^0-9])")
RE_ROMAN_SEASON = re.compile(
    r"(?i)(?<=[\u3400-\u9fff\u3040-\u30ff\uac00-\ud7af])[\s\u3000._-]*(VIII|VII|VI|IV|III|II|IX|X|V|I)(?=$|[\s\u3000._:：~～\-])"
)
_ROMAN_MAP = {"I": 1, "II": 2, "III": 3, "IV": 4, "V": 5, "VI": 6, "VII": 7, "VIII": 8, "IX": 9, "X": 10}
_CN_NUM_MAP = {"零": 0, "〇": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}

# Special episodes (S00 / OVA / OAD / SP / 特典 / 番外 / 花絮)
RE_SPECIAL_EPISODE = re.compile(
    r"(?<![A-Za-z0-9])(?:S00\s*[-_. ]?E\d+|OVA\s*\d*|OAD\s*\d*|SP\s*\d+|Special\s*\d*|NCOP\d*|NCED\d*|PV\s*\d+)(?![A-Za-z0-9])"
    r"|特别篇|特別篇|番外篇|特典|花絮|先导片|先導片|预告片|預告片",
    re.I,
)

# Anime vs Live-Action bidirectional signals (Defense 2)
RE_ANIME_SIGNAL = re.compile(
    r"动漫|動漫|动画|動畫|国漫|國漫|日漫|番剧|番劇|新番|动画版|動畫版|3D动画|3D動畫|动画片|動畫片|剧场版动画|劇場版動畫"
    r"|(?<![A-Za-z])(?:anime|animation|donghua)(?![A-Za-z])",
    re.I,
)
RE_LIVE_ACTION_SIGNAL = re.compile(
    r"真人版|真人剧|真人劇|电视剧|電視劇|陆剧|陸劇|国产剧|國產劇|国剧|國劇|网剧|網劇|美剧|美劇|韩剧|韓劇|日剧|日劇|港剧|港劇|台剧|台劇|连续剧|連續劇|领衔主演|領銜主演|主演\s*[:：]",
    re.I,
)

# Multi-work collection pack detection
RE_COLLECTION_PACK = re.compile(
    r"(?:电影|影视|影片|作品|系列|导演|主演|豆瓣|奥斯卡|高分|经典|动画|动漫)\s*(?:合集|全集|打包|系列)"
    r"|(?:全系列|导演作品集|系列作品|豆瓣\s*Top\s*\d+|\d+\s*部\s*(?:合集|全集|打包|连看)|三部曲|四部曲|五部曲|全\s*\d+\s*部)",
    re.I,
)

# TG public page message blocks & 4-level channel title regexes (115-media-hub style)
RE_TG_POST = re.compile(r'data-post="([^/"]+)/(\d+)"')
RE_TG_TEXT = re.compile(r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', re.S)
RE_TG_CAPTION = re.compile(r'<div class="tgme_widget_message_caption[^"]*"[^>]*>(.*?)</div>', re.S)
RE_TG_PHOTO = re.compile(
    r"""class="[^"]*(?:tgme_widget_message_photo_wrap|link_preview_image|tgme_widget_message_video_thumb)[^"]*"[^>]*style="[^"]*background-image:url\(['"]?(https?://[^'")]+)['"]?\)""",
    re.S | re.I,
)
RE_HTML_TAG = re.compile(r"<[^>]+>")
TG_CHANNEL_TITLE_REGEXES = (
    re.compile(r'<div[^>]+class="[^"]*\btgme_channel_info_header_title\b[^"]*"[^>]*>(.*?)</div>', re.I | re.S),
    re.compile(r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)["\']', re.I | re.S),
    re.compile(r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:title["\']', re.I | re.S),
    re.compile(r'<meta[^>]+name=["\']twitter:title["\'][^>]+content=["\']([^"\']+)["\']', re.I | re.S),
    re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S),
)

# Fake 《...》 channel/promo names blacklist
_FAKE_BOOK_TITLE_WORDS = (
    "频道", "頻道", "资源", "資源", "推荐", "推薦", "更新", "整理", "分享",
    "影屋", "影视", "影視", "搬运", "搬運", "通知", "公告", "防失联", "加群",
    "合集频道", "每日", "福利", "首发", "首發", "热播推荐",
)

# Lightweight Traditional -> Simplified table for common CJK movie/TV characters (zero external deps)
_T2S_MAP = {
    "劇": "剧", "動": "动", "畫": "画", "傳": "传", "說": "说", "龍": "龙", "鳳": "凤",
    "劍": "剑", "風": "风", "雲": "云", "漢": "汉", "國": "国", "華": "华", "書": "书",
    "記": "记", "夢": "梦", "戀": "恋", "愛": "爱", "號": "号", "島": "岛", "嶼": "屿",
    "歲": "岁", "時": "时", "機": "机", "長": "长", "門": "门", "問": "问", "開": "开",
    "關": "关", "電": "电", "視": "视", "錄": "录", "製": "制", "點": "点", "體": "体",
    "廣": "广", "慶": "庆", "餘": "余", "師": "师", "俠": "侠", "斬": "斩", "盜": "盗",
    "獵": "猎", "車": "车", "戰": "战", "紀": "纪", "實": "实", "網": "网", "盤": "盘",
    "資": "资", "頻": "频", "總": "总", "話": "话", "結": "结", "聲": "声", "雙": "双",
    "語": "语", "簡": "简", "無": "无", "刪": "删", "減": "减", "領": "领", "銜": "衔",
    "編": "编", "導": "导", "檔": "档", "壓": "压", "縮": "缩", "檔": "档", "鐵": "铁",
    "鋼": "钢", "萬": "万", "與": "与", "為": "为", "來": "来", "後": "后", "發": "发",
    "現": "现", "實": "实", "區": "区", "場": "场", "對": "对", "將": "将", "當": "当",
}
_T2S_TABLE = str.maketrans(_T2S_MAP)

_NORM_SEP_RE = re.compile(r"[\s\u3000\-_:：~～·•丨｜|¦.,，。!！?？'\"“”‘’()（）\[\]【】<>《》/\\]+")
_WORD_SPLIT_RE = re.compile(
    r"[\s\u3000:：·•.,，。!！?？（）【】\[\]<>《》/／\\＼_\-]+|(?<=[a-zA-Z])(?=\d)|(?<=\d)(?=[a-zA-Z])"
)

# Media quality spec rules (115-media-hub + odomu style)
_MEDIA_SPEC_RULES: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("resolution", re.compile(r"(?<![A-Za-z0-9])(?:4320p|8K)(?![A-Za-z0-9])", re.I), "8K"),
    ("resolution", re.compile(r"(?<![A-Za-z0-9])(?:2160p|4K|UHD)(?![A-Za-z0-9])", re.I), "4K"),
    ("resolution", re.compile(r"(?<![A-Za-z0-9])(?:1080p|1080i|FHD)(?![A-Za-z0-9])", re.I), "1080P"),
    ("resolution", re.compile(r"(?<![A-Za-z0-9])720p(?![A-Za-z0-9])", re.I), "720P"),
    ("source", re.compile(r"(?<![A-Za-z0-9])(?:BD[\s._-]?REMUX|REMUX)(?![A-Za-z0-9])", re.I), "REMUX"),
    ("source", re.compile(r"(?<![A-Za-z0-9])(?:BDMV|BLU[\s._-]?RAY|BDRip)(?![A-Za-z0-9])|蓝光原盘|藍光原盤|原盘ISO", re.I), "BluRay"),
    ("source", re.compile(r"(?<![A-Za-z0-9])WEB[\s._-]?DL(?![A-Za-z0-9])", re.I), "WEB-DL"),
    ("source", re.compile(r"(?<![A-Za-z0-9])WEB[\s._-]?Rip(?![A-Za-z0-9])", re.I), "WebRip"),
    ("source", re.compile(r"(?<![A-Za-z0-9])HDTV(?![A-Za-z0-9])", re.I), "HDTV"),
    ("hdr", re.compile(r"(?<![A-Za-z0-9])(?:DOLBY[\s._-]?VISION|DoVi|DV)(?![A-Za-z0-9])|杜比视界|杜比視界", re.I), "DV"),
    ("hdr", re.compile(r"(?<![A-Za-z0-9])HDR10(?:\+|plus)(?![A-Za-z0-9])", re.I), "HDR10+"),
    ("hdr", re.compile(r"(?<![A-Za-z0-9])HDR(?:10)?(?![A-Za-z0-9+])", re.I), "HDR"),
    ("codec", re.compile(r"(?<![A-Za-z0-9])(?:HEVC|[Hx]\.?265|AV1)(?![A-Za-z0-9])", re.I), "HEVC"),
    ("codec", re.compile(r"(?<![A-Za-z0-9])(?:AVC|[Hx]\.?264)(?![A-Za-z0-9])", re.I), "H.264"),
    ("audio", re.compile(r"(?<![A-Za-z0-9])ATMOS(?![A-Za-z0-9])|杜比全景声|全景声", re.I), "Atmos"),
    ("audio", re.compile(r"(?<![A-Za-z0-9])(?:TrueHD|DTS[\s._-]?HD[\s._-]?MA|DTS[\s._-]?X)(?![A-Za-z0-9])", re.I), "TrueHD/DTS-HD"),
    ("fps", re.compile(r"(?<![A-Za-z0-9])(?:60fps|60帧|120fps|120帧)(?![A-Za-z0-9])", re.I), "高帧率"),
)

_NO_CHINESE_SUB_RE = re.compile(r"无(?:中文字幕|中字|字幕)|無(?:中文字幕|中字|字幕)|(?<![A-Za-z])(?:RAW|unsubbed|no[\s._-]?subs?)(?![A-Za-z])|生肉", re.I)
_CHINESE_SUB_RE = re.compile(r"(?<![无無没沒])(?:内封(?:简繁英|简繁中英|简繁|简中|繁中|中英|中文)|内嵌中字|中字|简繁|雙語|双语|中英|(?<![A-Za-z])(?:CHS|CHT|SC|TC)(?![A-Za-z]))", re.I)
_MANDARIN_RE = re.compile(r"国语|國語|国配|國配|国粤|國粵", re.I)
_CANTONESE_RE = re.compile(r"粤语|粵語|国粤|國粵", re.I)

# Technical / trailing noise pattern for clean title extraction
_TRAILING_NOISE_RE = re.compile(
    r"(?:[\s._\-|｜/]+|(?<=[\u4e00-\u9fff]))(?:"
    r"S\d{1,2}(?:[-~]S?\d{1,2})?(?:E\d{1,4}(?:[-~]E?\d{1,4})?)?"
    r"|EP?\d{1,4}(?:[-~]EP?\d{1,4})?"
    r"|第\s*[0-9一二三四五六七八九十两百]+\s*[季部集话話期]"
    r"|更新至.*|更至.*|连载至.*|連載至.*|全\s*\d+\s*[集话話期]"
    r"|4K|8K|2160p|1080p|1080i|720p|480p|UHD|FHD|HDR10\+?|HDR|DoVi|DV|杜比视界|杜比全景声|全景声"
    r"|REMUX|WEB[\-.]?DL|WEB[\-.]?Rip|Blu[\-.]?Ray|BDRip|BDMV|HDTV|HEVC|AVC|H\.?26[45]|x26[45]|AV1|10bit|AAC|FLAC|Atmos|TrueHD|DTS"
    r"|高码|高碼|高帧|高幀|60帧|60fps|原盘|原盤|无水印|無水印|未删减|未刪減|完结|完結|珍藏版|典藏版|特效字幕|内封.*|内嵌.*|简繁.*|国语.*|國語.*|粤语.*|粵語.*|中字.*|双语.*|雙語.*|中英.*|生肉"
    r")(?=$|[\s._\-\[\]【】()（）/|,，。·])",
    re.I,
)


@dataclass
class Candidate:
    link_type: str  # "115" | "magnet" | "ed2k"
    url: str
    password: str = ""
    title: str = ""
    source: str = ""  # "pansou" | "tg:<channel>" | "manual"
    published_at: str = ""
    image_url: str = ""


@dataclass
class ShareSnapResult:
    available: bool
    file_count: int = 0
    fingerprint: str = ""
    file_names: list[str] = field(default_factory=list)
    share_title: str = ""
    items: list[dict[str, Any]] = field(default_factory=list)
    partial: bool = False


@dataclass
class ParsedTitle:
    clean_title: str
    aliases: list[str] = field(default_factory=list)
    year: int | None = None
    season: int | None = None
    kind_hint: str = ""  # "movie" | "tv" | ""
    is_collection_pack: bool = False
    anime_signal: str = "neutral"  # "anime" | "live_action" | "neutral"
    tags: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Link parsing
# ---------------------------------------------------------------------------


def parse_115_share_code(url: str) -> tuple[str, str]:
    """Return ``(share_code, password)`` from a 115 share URL (supports query & #pwd)."""
    m = RE_115_SHARE.search(url or "")
    if not m:
        return "", ""
    code = m.group(1)
    parsed = urlparse(m.group(0))
    qs = parse_qs(parsed.query)
    pwd = ""
    for key in ("password", "pwd", "receive_code", "access_code", "passcode", "code"):
        vals = qs.get(key) or []
        if vals and vals[0].strip():
            cand_p = vals[0].strip()
            if re.fullmatch(r"[A-Za-z0-9]{4}", cand_p):
                pwd = cand_p
                break
    if not pwd and parsed.fragment:
        frag = unquote(parsed.fragment).strip()
        if re.fullmatch(r"[A-Za-z0-9]{4}", frag):
            pwd = frag
    if not pwd:
        pm = RE_PWD.search(url or "")
        if pm:
            pwd = pm.group(1)
    return code, pwd


def extract_candidates_from_text(text: str, *, source: str = "", published_at: str = "") -> list[Candidate]:
    """Extract 115 share links (with nearby password), magnet, and ed2k links from free text."""
    if not text:
        return []
    title_line = _pick_best_display_line(text)[:120]
    seen: set[str] = set()
    out: list[Candidate] = []

    for m in RE_115_SHARE.finditer(text):
        raw_url = m.group(0).rstrip(".,;!?")
        code, pwd = parse_115_share_code(raw_url)
        if not pwd:
            tail = text[m.end() : m.end() + 80]
            pm = RE_PWD.search(tail)
            if pm:
                pwd = pm.group(1)
        canonical = f"https://115cdn.com/s/{code}" + (f"?password={pwd}" if pwd else "")
        key = f"115:{code}"
        if key not in seen:
            seen.add(key)
            out.append(Candidate("115", canonical, pwd, title_line, source, published_at))

    for m in RE_MAGNET.finditer(text):
        u = m.group(0).rstrip(".,;!?")
        btih = u.split("btih:")[1][:40].lower()
        key = f"magnet:{btih}"
        if key not in seen:
            seen.add(key)
            out.append(Candidate("magnet", u, "", title_line, source, published_at))

    for m in RE_ED2K.finditer(text):
        u = m.group(0).rstrip(".,;!?")
        key = f"ed2k:{hashlib.sha1(u.encode()).hexdigest()[:16]}"
        if key not in seen:
            seen.add(key)
            out.append(Candidate("ed2k", u, "", title_line, source, published_at))

    return out


# ---------------------------------------------------------------------------
# Unified title cleaning, normalization, spec scoring & 4-defense filtering
# ---------------------------------------------------------------------------


def _chinese_number(value: str) -> int | None:
    text = (value or "").strip()
    if not text:
        return None
    if text.isdigit():
        return int(text)
    total = 0
    current = 0
    for ch in text:
        if ch in _CN_NUM_MAP:
            current = _CN_NUM_MAP[ch]
        elif ch == "十":
            total += (current or 1) * 10
            current = 0
        elif ch == "百":
            total += (current or 1) * 100
            current = 0
        else:
            return None
    return total + current


def normalize_title_key(text: str) -> str:
    """Punctuation/whitespace-insensitive, simplified-Chinese normalized comparison key."""
    s = unicodedata.normalize("NFKC", html.unescape(str(text or ""))).translate(_T2S_TABLE).casefold()
    return _NORM_SEP_RE.sub("", s)


def is_title_link_like(text: str) -> bool:
    """Return True if text contains only URLs / links / symbols and no real title words."""
    s = str(text or "").strip()
    if not s:
        return True
    rem = RE_115_SHARE.sub(" ", s)
    rem = RE_MAGNET.sub(" ", rem)
    rem = RE_ED2K.sub(" ", rem)
    rem = re.sub(r"https?://\S+", " ", rem, flags=re.I)
    rem = RE_PWD.sub(" ", rem)
    rem = re.sub(r"[\s\-—_·•|｜,，。;；:：!！?？/\\()（）\[\]【】<>《》@#]+", "", rem)
    return not rem


def _pick_best_display_line(raw_text: str) -> str:
    lines = [ln.strip() for ln in str(raw_text or "").splitlines() if ln.strip()]
    if not lines:
        return ""
    for ln in lines:
        if re.match(r"^(?:名称|名稱|片名|剧名|劇名|标题|標題|资源名称|資源名稱)\s*[:：]", ln, re.I):
            return ln
    for ln in lines:
        if is_title_link_like(ln):
            continue
        if ln.startswith(("@", "tg://")):
            continue
        # Skip lines that are ONLY hashtags like "#国漫 #4K"
        if not re.sub(r"#[^\s#]+", "", ln).strip():
            continue
        return ln
    return lines[0]


def is_collection_pack(text: str) -> bool:
    """Detect multi-movie / director / franchise packs (NOT single-TV-show full seasons)."""
    s = str(text or "")
    if not s:
        return False
    return bool(RE_COLLECTION_PACK.search(s))


def detect_anime_signal(text: str) -> str:
    """Return 'anime', 'live_action', or 'neutral' based on explicit cues in text."""
    s = str(text or "")
    has_anime = bool(RE_ANIME_SIGNAL.search(s))
    has_live = bool(RE_LIVE_ACTION_SIGNAL.search(s))
    if has_anime and not has_live:
        return "anime"
    if has_live and not has_anime:
        return "live_action"
    if has_anime and has_live:
        # "动画版" explicitly wins over generic "国产剧", while "真人版" wins over generic "动漫改编"
        if re.search(r"动画版|動畫版|3D动画|3D動畫|国漫|國漫|番剧|番劇", s):
            return "anime"
        if re.search(r"真人版|真人剧|真人劇|领衔主演|領銜主演", s):
            return "live_action"
    return "neutral"


def extract_media_specs(text: str) -> list[str]:
    """Extract normalized quality/spec tags (checking negative sub markers before positive)."""
    raw = str(text or "").strip()
    if not raw:
        return []
    specs: list[str] = []
    seen: set[str] = set()

    def _add(val: str) -> None:
        key = val.upper()
        if key not in seen:
            seen.add(key)
            specs.append(val)

    for _grp, pat, label in _MEDIA_SPEC_RULES:
        if pat.search(raw):
            _add(label)

    if _NO_CHINESE_SUB_RE.search(raw):
        _add("无中字")
    elif _CHINESE_SUB_RE.search(raw):
        _add("中字")
    if _MANDARIN_RE.search(raw):
        _add("国语")
    if _CANTONESE_RE.search(raw):
        _add("粤语")
    return specs


def score_media_quality(
    text: str,
    size_bytes: int = 0,
    *,
    prefer_resolution: str = "",
    prefer_source: str = "",
    prefer_chinese_sub: bool = False,
    strict: bool = False,
) -> tuple[bool, int, list[str]]:
    """Score a release/filename by quality specs + optional user preferences (zero deps)."""
    specs = extract_media_specs(text)
    spec_set = {s.upper() for s in specs}

    score = 0
    if "8K" in spec_set:
        score += 48
    elif "4K" in spec_set:
        score += 40
    elif "1080P" in spec_set:
        score += 25
    elif "720P" in spec_set:
        score += 10

    if "REMUX" in spec_set:
        score += 30
    elif "BLURAY" in spec_set:
        score += 24
    elif "WEB-DL" in spec_set:
        score += 18
    elif "WEBRIP" in spec_set:
        score += 14
    elif "HDTV" in spec_set:
        score += 8

    if "DV" in spec_set:
        score += 15
    if "HDR10+" in spec_set:
        score += 12
    elif "HDR" in spec_set:
        score += 10
    if "ATMOS" in spec_set:
        score += 8
    elif "TRUEHD/DTS-HD" in spec_set:
        score += 6
    if "高帧率" in spec_set:
        score += 6

    if "无中字" in spec_set:
        score -= 15
    elif "中字" in spec_set:
        score += 12
    if "国语" in spec_set:
        score += 6

    if prefer_resolution:
        want = prefer_resolution.strip().upper()
        if want in spec_set:
            score += 100
        elif strict:
            return False, 0, specs

    if prefer_source:
        want = prefer_source.strip().upper()
        if want in spec_set:
            score += 100
        elif strict:
            return False, 0, specs

    if prefer_chinese_sub:
        if "中字" in spec_set and "无中字" not in spec_set:
            score += 100
        elif strict:
            return False, 0, specs

    # Tiny tie-breaker from size (capped so specs always dominate)
    if size_bytes > 0:
        score += min(15, int(size_bytes // (512 * 1024 * 1024)))

    return True, score, specs


def _strip_single_title_segment(segment: str) -> tuple[str, int | None, int | None]:
    """Clean one candidate title segment while protecting in-title years like 《2012》 or 《银翼杀手 2049》."""
    t = unicodedata.normalize("NFKC", html.unescape(str(segment or ""))).strip()
    if not t:
        return "", None, None

    # Remove URLs & passwords
    t = RE_115_SHARE.sub(" ", t)
    t = RE_MAGNET.sub(" ", t)
    t = RE_ED2K.sub(" ", t)
    t = re.sub(r"https?://\S+", " ", t, flags=re.I)
    t = RE_PWD.sub(" ", t)

    # Remove emojis & decorative pictographs (keep CJK/ASCII/punctuation)
    t = re.sub(r"[\U00010000-\U0010ffff\u2600-\u27BF\uFE0F\u200D]", " ", t)
    # Remove file extension if filename
    t = re.sub(r"\.(?:mkv|mp4|avi|ts|m2ts|rmvb|mov|webm|flv|wmv|iso)$", "", t, flags=re.I)
    # Remove leading hashtags (#国漫 #4K)
    t = re.sub(r"^(?:\s*#[^\s#]+)+\s*", "", t)

    # Extract explicit season before stripping (supports S03E01, S03, Season 3, 第3季, Roman II)
    season_num: int | None = None
    sm = re.search(r"(?:[Ss](?:eason)?\s*0*(\d{1,2})(?=[Ee][Pp]?\d|[^0-9A-Za-z]|$)|第\s*([0-9一二三四五六七八九十两]{1,4})\s*季)", t, re.I)
    if sm:
        season_num = int(sm.group(1)) if sm.group(1) else _chinese_number(sm.group(2))
    else:
        rm = RE_ROMAN_SEASON.search(t)
        if rm:
            season_num = _ROMAN_MAP.get(rm.group(1).upper())

    # Prefer 《...》 ONLY when it is not a channel/promo name; strip fake 《频道名》 so line can advance!
    for bm in re.finditer(r"《([^《》]{1,60})》", t):
        inner = bm.group(1).strip()
        if inner and not any(w in inner for w in _FAKE_BOOK_TITLE_WORDS):
            t = inner
            break
    else:
        t = re.sub(
            r"《([^《》]{1,60})》",
            lambda m: "" if any(w in m.group(1) for w in _FAKE_BOOK_TITLE_WORDS) else m.group(0),
            t,
        ).strip()
        if not t:
            return "", None, season_num
        # Remove leading bracket tags like 【国漫】 [LoliHouse] (4K)
        t = re.sub(r"^(?:\s*[【\[（(][^】\]）)]{1,32}[】\]）)])+\s*", "", t)
        # Remove common TG field prefixes
        t = re.sub(
            r"^(?:名称|名稱|片名|剧名|劇名|标题|標題|资源名称|資源名稱|资源|資源|电影|電影|剧集|劇集|动漫|動漫|番剧|番劇|综艺|綜藝)\s*[:：]\s*",
            "",
            t.strip(),
            flags=re.I,
        )

    # Extract explicit parenthesized year first: "银翼杀手 2049 (2017)" -> year=2017, title keeps "银翼杀手 2049"!
    year_num: int | None = None
    py = re.search(r"[（(\[]\s*((?:19|20)\d{2})\s*[）)\]]", t)
    if py:
        year_num = int(py.group(1))
        t = (t[: py.start()] + " " + t[py.end() :]).strip()

    # Cut at first technical/episode suffix (does NOT blindly cut 19xx/20xx years!)
    nm = _TRAILING_NOISE_RE.search(t)
    if nm and nm.start() > 0:
        t = t[: nm.start()].strip()

    # Remove remaining trailing bracket tags e.g. "[4K]" "(未删减)"
    t = re.sub(r"(?:\s*[【\[（(][^】\]）)]{1,32}[】\]）)])+\s*$", "", t).strip()

    # Handle trailing standalone year ONLY if prefix still has non-year title text
    # e.g. "庆余年 2024" -> title="庆余年", year=2024; "2012" -> title="2012", year=None;
    # "银翼杀手 2049" -> 2049 > current_max_release_year (2030) so NOT stripped!
    if year_num is None:
        ty = re.search(r"^(.*?\S)\s+((?:19|20)\d{2})$", t)
        if ty:
            cand_prefix = ty.group(1).strip()
            cand_yr = int(ty.group(2))
            if 1900 <= cand_yr <= 2030 and cand_prefix and not re.fullmatch(r"\d+", cand_prefix):
                # Keep famous year-in-title films when there is no second year? No, "1917" has no prefix!
                year_num = cand_yr
                t = cand_prefix

    # Replace dot/underscore separators in pure-ASCII filenames (e.g. "Breaking.Bad" -> "Breaking Bad")
    if re.fullmatch(r"[A-Za-z0-9._\-\s'&:]+", t) and "." in t:
        t = re.sub(r"[._]+", " ", t)

    t = re.sub(r"\s+", " ", t)
    t = t.strip(" -—:：,，.。·•★☆※▶▷►（([【）)]】")
    return t, year_num, season_num


def parse_raw_title(raw_text: str, raw_url: str = "") -> ParsedTitle:
    """Unified title parser for TG messages, PanSou results, and /deliver free text."""
    full_text = str(raw_text or "")
    specs = extract_media_specs(full_text)
    pack = is_collection_pack(full_text)
    anime_sig = detect_anime_signal(full_text)

    kind_hint = ""
    if re.search(r"S\d{1,2}E\d{1,4}|第\s*\d+\s*[集季话話期]|全\s*\d+\s*[集话話期]|更新至|更至|季|剧集|电视剧|动漫|番剧", full_text, re.I):
        kind_hint = "tv"
    elif re.search(r"电影|電影|剧场版|劇場版", full_text):
        kind_hint = "movie"

    # Extract explicit year anywhere in full text as fallback
    global_year: int | None = None
    ym = re.search(r"[（(\[]\s*((?:19|20)\d{2})\s*[）)\]]", full_text)
    if ym:
        y = int(ym.group(1))
        if 1900 <= y <= 2030:
            global_year = y

    candidates_lines: list[str] = []
    for ln in full_text.splitlines():
        s = ln.strip()
        if not s or is_title_link_like(s) or s.startswith(("@", "tg://")):
            continue
        if re.match(r"^(?:名称|名稱|片名|剧名|劇名|标题|標題|资源名称|資源名稱)\s*[:：]", s, re.I):
            candidates_lines.insert(0, s)
        else:
            candidates_lines.append(s)

    # Fallback filename from ed2k or magnet dn=
    url_str = str(raw_url or "")
    fname = ""
    em = re.match(r"^ed2k://\|file\|([^|]+)\|", url_str, re.I)
    if em:
        fname = unquote(em.group(1))
    else:
        dm = re.search(r"[?&]dn=([^&]+)", url_str, re.I)
        if dm:
            fname = unquote(dm.group(1).replace("+", " "))
    if fname:
        candidates_lines.append(fname)

    clean_title = ""
    aliases: list[str] = []
    found_year = global_year
    found_season: int | None = None

    for line in candidates_lines:
        # Skip pure hashtag lines
        if not re.sub(r"#[^\s#]+", "", line).strip():
            continue
        # Remove URLs before splitting by | or /
        no_url = re.sub(r"https?://\S+|ed2k://\S+|magnet:\?\S+", " ", line, flags=re.I)
        parts = [p.strip() for p in re.split(r"[|｜/／]", no_url) if p.strip()]
        if not parts:
            parts = [no_url]

        cleaned_parts: list[str] = []
        for seg in parts[:4]:
            ct, yr, sea = _strip_single_title_segment(seg)
            if yr and found_year is None:
                found_year = yr
            if sea and found_season is None:
                found_season = sea
            if ct and re.search(r"[\u4e00-\u9fffA-Za-z0-9]", ct) and not any(w == ct for w in _FAKE_BOOK_TITLE_WORDS):
                if ct not in cleaned_parts:
                    cleaned_parts.append(ct)

        if cleaned_parts:
            # Prefer Chinese segment as primary title if bilingual ("The Bear / 熊家餐馆")
            cjk = [p for p in cleaned_parts if re.search(r"[\u4e00-\u9fff]", p)]
            ordered = cjk + [p for p in cleaned_parts if p not in cjk]
            clean_title = ordered[0]
            aliases = ordered[1:]
            break

    return ParsedTitle(
        clean_title=clean_title,
        aliases=aliases,
        year=found_year,
        season=found_season,
        kind_hint=kind_hint,
        is_collection_pack=pack,
        anime_signal=anime_sig,
        tags=specs,
    )


def extract_clean_title(raw_text: str, raw_url: str = "") -> str:
    return parse_raw_title(raw_text, raw_url).clean_title


def title_matches_resource(resource_title: str, expected_titles: Iterable[str]) -> bool:
    """Word-boundary match preventing short-title false substring hits (odomu matching.py style)."""
    raw_res = str(resource_title or "").strip()
    if not raw_res:
        return False
    norm_res = unicodedata.normalize("NFKC", html.unescape(raw_res)).translate(_T2S_TABLE).casefold()
    comp_res = _WORD_SPLIT_RE.sub(" ", norm_res).strip()
    if not comp_res:
        return False

    def _is_word(ch: str) -> bool:
        return bool(ch) and (ch.isalnum() or "\u3400" <= ch <= "\u9fff")

    for raw_t in expected_titles:
        if not raw_t:
            continue
        norm_t = unicodedata.normalize("NFKC", html.unescape(str(raw_t))).translate(_T2S_TABLE).casefold()
        comp_t = _WORD_SPLIT_RE.sub(" ", norm_t).strip()
        if not comp_t:
            continue
        start = 0
        while True:
            idx = comp_res.find(comp_t, start)
            if idx < 0:
                break
            prev_ch = comp_res[idx - 1] if idx > 0 else ""
            nxt_idx = idx + len(comp_t)
            nxt_ch = comp_res[nxt_idx] if nxt_idx < len(comp_res) else ""
            # For CJK titles of length >= 2, allow direct adjacent CJK punctuation/tags like "庆余年第二季"
            if len(comp_t) >= 2 and re.search(r"[\u4e00-\u9fff]", comp_t):
                return True
            if not _is_word(prev_ch) and not _is_word(nxt_ch):
                return True
            start = idx + 1
    return False


def extract_seasons_mentioned(name: str) -> set[int]:
    """Extract all season numbers explicitly mentioned in a release/share title (supporting ranges like S01-S02)."""
    text = str(name or "")
    if not text:
        return set()
    seasons_found: set[int] = set()
    # Multi-season ranges: S01-S02, S01~03, 1-3季, 第1-3季
    for m in re.finditer(r"(?<![A-Za-z0-9])[Ss]0*(\d{1,2})\s*[-~—–至]+\s*[Ss]?0*(\d{1,2})(?![A-Za-z0-9])", text):
        a, b = int(m.group(1)), int(m.group(2))
        if 1 <= a <= b <= 50:
            seasons_found.update(range(a, b + 1))
    for m in re.finditer(r"第?\s*([0-9一二三四五六七八九十两]{1,3})\s*[-~—–至]+\s*([0-9一二三四五六七八九十两]{1,3})\s*季", text):
        a, b = _chinese_number(m.group(1)), _chinese_number(m.group(2))
        if a is not None and b is not None and 1 <= a <= b <= 50:
            seasons_found.update(range(a, b + 1))
    for m in re.finditer(r"全\s*([0-9一二三四五六七八九十两]{1,3})\s*季", text):
        n = _chinese_number(m.group(1))
        if n is not None and 1 <= n <= 50:
            seasons_found.update(range(1, n + 1))
    # Directory / SxxExx / Season N / 第N季 / standalone S01 (e.g. "S01.2160p", "S01全", "S01-REMUX")
    for m in re.finditer(r"(?:^|/)[Ss](\d{1,2})(?=/)", text):
        v = int(m.group(1))
        if 1 <= v <= 50:
            seasons_found.add(v)
    for m in re.finditer(r"[Ss](\d{1,2})\s*[-_. ]?[Ee][Pp]?\d{1,4}", text):
        v = int(m.group(1))
        if 1 <= v <= 50:
            seasons_found.add(v)
    for m in re.finditer(r"(?<![A-Za-z0-9])[Ss]0*(\d{1,2})(?![A-Za-z0-9])", text):
        v = int(m.group(1))
        if 1 <= v <= 50:
            seasons_found.add(v)
    for m in re.finditer(r"(?<![A-Za-z0-9])[Ss]eason\s*0*(\d{1,2})(?![0-9])", text, re.I):
        v = int(m.group(1))
        if 1 <= v <= 50:
            seasons_found.add(v)
    for m in re.finditer(r"第\s*([0-9一二三四五六七八九十两]{1,4})\s*季", text):
        v = _chinese_number(m.group(1))
        if v is not None and 1 <= v <= 50:
            seasons_found.add(v)
    return seasons_found


def contains_other_season(name: str, target_season: int) -> bool:
    """Return True if filename/title explicitly marks a DIFFERENT season from ``target_season``."""
    seasons_found = extract_seasons_mentioned(name)
    if not seasons_found:
        return False
    return target_season not in seasons_found


def extract_zh_episode_numbers(title: str, *, upper: int = 1000) -> set[int]:
    """Extract explicit Chinese/numeric episode numbers/ranges (e.g. 更4, 更新至10集, 05-14集, 第十一集)."""
    text = str(title or "")
    if not text or upper <= 0:
        return set()
    eps: set[int] = set()
    cap = min(int(upper), 1000)
    # 1. Explicit numeric ranges with 集/话/期: "05-14集", "1-14集", "1--32全集", "第01~12话"
    for m in re.finditer(r"(?<!\d)(?:第\s*)?0*(\d{1,4})\s*(?:[-~—–至]+|\+)\s*0*(\d{1,4})\s*(?:全?集|话|話|期)", text):
        a, b = int(m.group(1)), int(m.group(2))
        if 1 <= a <= b <= cap:
            eps.update(range(a, b + 1))
    # 2. Cumulative markers: "更新至10集", "更至10集", "更至10", "全22集", "共24集", "更4" (reject "更4K"/"更1080P")
    for m in re.finditer(r"(?:更新至|更至|全|共)\s*([0-9一二三四五六七八九十百两]{1,5})\s*(?:集|话|話|期)?(?![A-Za-z0-9])", text):
        # Skip "全X季" (handled by season parser) and "全集" without number
        after = text[m.end():m.end() + 1]
        if after == "季":
            continue
        n = _chinese_number(m.group(1))
        if n is not None and 1 <= n <= cap:
            eps.update(range(1, n + 1))
    for m in re.finditer(r"(?<![更a-zA-Z0-9])更\s*0*(\d{1,4})\s*(?:集|话|話|期)?(?![A-Za-z0-9])", text):
        n = int(m.group(1))
        if 1 <= n <= cap:
            eps.update(range(1, n + 1))
    # 3. Single Chinese/numeric episode: "第十一集", "第6集", "第12话"
    for m in re.finditer(r"第\s*([0-9一二三四五六七八九十百两]{1,5})\s*(?:集|话|話|期)", text):
        n = _chinese_number(m.group(1))
        if n is not None and 1 <= n <= cap:
            eps.add(n)
    return eps


def is_special_episode(filename: str) -> bool:
    """Return True if filename represents S00 / OVA / OAD / SP / extra special content."""
    return bool(RE_SPECIAL_EPISODE.search(str(filename or "")))


_RE_TMDB_TAG = re.compile(r"(?:\{|\[|\(|(?<![a-z0-9]))tmdb(?:id)?[\s_:=/-]+(\d{2,9})(?![0-9])", re.I)
_RE_SERIES_FOR_MOVIE = re.compile(
    r"(?<![A-Za-z0-9])[Ss]0?[1-9]\d?(?:\s*[-_. ]?[Ee][Pp]?\d{1,4})?(?![A-Za-z0-9])"
    r"|(?<![A-Za-z0-9])[Ee][Pp]0?\d{1,3}(?![A-Za-z0-9])"
    r"|(?<![A-Za-z0-9])[Ss]eason\s*0?[1-9]\d?(?![0-9])"
    r"|第\s*[0-9一二三四五六七八九十两]{1,4}\s*季"
    r"|(?:全|更新至|更至|共)\s*\d{1,4}\s*集",
    re.I,
)
_CJK_ALLOWED_SUFFIX = re.compile(
    r"^(?:第[0-9一二三四五六七八九十两]{1,4}[季部集话回]|剧场版|电影版|真人版|动画版|无删减|加长版|导演剪辑|未删减|蓝光|高码|国语|粤语|中字|全集|合集|番外|完结)"
)


def extract_tmdb_ids(text: str) -> set[int]:
    """Extract explicit TMDB ID tags such as ``{tmdbid-253797}`` or ``{tmdb-1303034}``."""
    out: set[int] = set()
    for m in _RE_TMDB_TAG.finditer(str(text or "")):
        try:
            v = int(m.group(1))
            if v > 0:
                out.add(v)
        except ValueError:
            pass
    return out


def looks_like_series(text: str) -> bool:
    """Return True if title/filename carries explicit TV-series season/episode markers."""
    return bool(_RE_SERIES_FOR_MOVIE.search(str(text or "")))


def strict_title_matches(resource_text: str, expected_titles: Iterable[str]) -> bool:
    """Strict title match blocking short-word/description false hits (e.g. TG full-text matches)."""
    raw_res = str(resource_text or "").strip()
    if not raw_res:
        return False
    # Check both first line (title line) and cleaned title; ignore trailing long synopses
    first_line = raw_res.splitlines()[0].strip()
    cleaned = extract_clean_title(first_line) or first_line
    targets = [first_line, cleaned]
    if len(raw_res) <= 180:
        targets.append(raw_res)

    def _is_cjk(ch: str) -> bool:
        return bool(ch) and ("\u3400" <= ch <= "\u9fff")

    def _is_word(ch: str) -> bool:
        return bool(ch) and (ch.isalnum() or _is_cjk(ch))

    for candidate_seg in targets:
        norm_res = unicodedata.normalize("NFKC", html.unescape(candidate_seg)).translate(_T2S_TABLE).casefold()
        comp_res = _WORD_SPLIT_RE.sub(" ", norm_res).strip()
        if not comp_res:
            continue
        for raw_t in expected_titles:
            if not raw_t:
                continue
            norm_t = unicodedata.normalize("NFKC", html.unescape(str(raw_t))).translate(_T2S_TABLE).casefold()
            comp_t = _WORD_SPLIT_RE.sub(" ", norm_t).strip()
            if not comp_t:
                continue
            has_cjk = bool(re.search(r"[\u3400-\u9fff]", comp_t))
            start = 0
            while True:
                idx = comp_res.find(comp_t, start)
                if idx < 0:
                    break
                prev_ch = comp_res[idx - 1] if idx > 0 else ""
                nxt_idx = idx + len(comp_t)
                nxt_ch = comp_res[nxt_idx] if nxt_idx < len(comp_res) else ""
                if not _is_word(prev_ch) and not _is_word(nxt_ch):
                    return True
                if has_cjk and len(comp_t) >= 2:
                    # Reject embedded CJK inside a different title like "幸福伽菜子的快乐..."
                    # Allow only clean left boundary (non-CJK) and either non-CJK right or known suffix
                    left_ok = not _is_cjk(prev_ch)
                    rest_right = comp_res[nxt_idx:]
                    right_ok = (not _is_cjk(nxt_ch)) or bool(_CJK_ALLOWED_SUFFIX.match(rest_right))
                    if left_ok and right_ok:
                        return True
                start = idx + 1
    return False


def evaluate_candidate_match(
    text: str,
    *,
    sub_title: str,
    sub_year: int | None = None,
    sub_tmdb_id: int | None = None,
    sub_alt_titles: Iterable[str] | None = None,
    require_title_match: bool = False,
    kind: str = "tv",
    is_anime: bool = False,
    season: int = 1,
    allow_multi_season: bool = False,
    include_keywords: Iterable[str] | None = None,
    exclude_keywords: Iterable[str] | None = None,
    has_homonym_conflict: bool = False,
) -> tuple[bool, str, int]:
    """Apply anti-mismatch defenses (TMDB ID / Movie↔Series / Title / Year / Anime↔Live / Season / Keywords).

    Returns ``(accepted, reason_code, bonus_score)``.
    """
    raw = str(text or "").strip()
    if not raw:
        return True, "ok", 0
    low = raw.lower()
    bonus = 0

    # Defense 0a: explicit TMDB ID tag must match when present
    found_tmdbs = extract_tmdb_ids(raw)
    tmdb_confirmed = False
    if sub_tmdb_id and found_tmdbs:
        try:
            expected_id = int(sub_tmdb_id)
        except (TypeError, ValueError):
            expected_id = 0
        if expected_id > 0:
            if expected_id not in found_tmdbs:
                return False, "tmdb_mismatch", 0
            tmdb_confirmed = True
            bonus += 50

    # Defense 0b: movie subscription must NEVER accept TV-series season/episode shares
    if kind == "movie" and looks_like_series(raw):
        return False, "series_excluded_for_movie", 0

    # Defense 0c: strict title verification for non-TMDB sources / share snapshots
    if require_title_match and not tmdb_confirmed:
        expected_titles = [sub_title, *(sub_alt_titles or ())]
        if any(str(t or "").strip() for t in expected_titles):
            # Generic season-only folder names (e.g. "Season 01" / "S01") carry no work title;
            # skip title rejection on them when candidate title itself already matched.
            generic_folder = bool(re.fullmatch(
                r"(?:[Ss](?:eason)?\s*0*\d{1,2}|第\s*[0-9一二三四五六七八九十两]{1,4}\s*季|4[Kk]|2160[Pp]|1080[Pp]|720[Pp]|BD|BluRay|WEB-DL|合集|正片|\s)+",
                raw,
                re.I,
            ))
            if not generic_folder and not strict_title_matches(raw, expected_titles):
                return False, "title_mismatch", 0
            if not generic_folder:
                bonus += 15

    # Defense 4a: explicit exclude / include keywords
    for ex in exclude_keywords or ():
        ex_s = str(ex or "").strip().lower()
        if ex_s and ex_s in low:
            return False, "exclude_keyword", 0

    inc_list = [str(k or "").strip().lower() for k in (include_keywords or ()) if str(k or "").strip()]
    if inc_list and not any(k in low for k in inc_list):
        return False, "include_keyword_missed", 0

    # Defense 1: explicit year check (exclude years that are part of sub_title itself like "2049" / "1917")
    title_years = set(re.findall(r"(?<!\d)((?:19|20)\d{2})(?!\d)", str(sub_title or "")))
    found_years = [
        int(y) for y in re.findall(r"(?<!\d)((?:19|20)\d{2})(?!\d)", raw)
        if y not in title_years and 1900 <= int(y) <= 2030
    ]
    year_confirmed = False
    if sub_year and found_years:
        if all(abs(y - int(sub_year)) > 1 for y in found_years):
            return False, "year_mismatch", 0
        year_confirmed = True
        bonus += 25

    # Defense 2: bidirectional Anime <-> Live-Action mutex
    sig = detect_anime_signal(raw)
    if is_anime:
        if sig == "live_action":
            return False, "live_action_excluded", 0
        if sig == "anime":
            bonus += 35
    else:
        if sig == "anime":
            return False, "anime_excluded", 0
        if sig == "live_action":
            bonus += 20

    # Multi-season isolation for TV when allow_multi_season is False
    if kind == "tv" and not allow_multi_season:
        if contains_other_season(raw, int(season or 1)):
            return False, "other_season", 0

    # Defense 4b: homonym conflict guard — reject completely ambiguous candidates lacking year & anime/live cues
    if has_homonym_conflict and not year_confirmed and sig == "neutral":
        return False, "ambiguous_homonym", 0

    return True, "ok", bonus


# ---------------------------------------------------------------------------
# PanSou API client
# ---------------------------------------------------------------------------


async def search_pansou(
    client: httpx.AsyncClient,
    base_url: str,
    keyword: str,
    *,
    username: str = "",
    password: str = "",
    channels: list[str] | None = None,
    src: str = "",
    plugins: list[str] | None = None,
) -> list[Candidate]:
    """Query PanSou ``POST /api/search`` for 115 / magnet / ed2k links."""
    base = (base_url or "").strip().rstrip("/")
    if not base or not keyword.strip():
        return []

    headers: dict[str, str] = {"Content-Type": "application/json"}
    if username and password:
        login = await client.post(
            f"{base}/api/auth/login",
            json={"username": username, "password": password},
            timeout=15.0,
        )
        if login.status_code == 200:
            token = (login.json() or {}).get("token") or (login.json().get("data") or {}).get("token")
            if token:
                headers["Authorization"] = f"Bearer {token}"

    payload: dict[str, Any] = {
        "kw": keyword.strip(),
        "cloud_types": ["115", "magnet", "ed2k"],
    }
    if src:
        payload["src"] = src
    if plugins:
        payload["plugins"] = plugins
    if channels:
        payload["channels"] = channels

    resp = await client.post(f"{base}/api/search", json=payload, headers=headers, timeout=25.0)
    resp.raise_for_status()
    data = resp.json() or {}
    root = data.get("data") if isinstance(data.get("data"), dict) else data
    merged = root.get("merged_by_type") if isinstance(root, dict) else None

    candidates: list[Candidate] = []
    if isinstance(merged, dict):
        for ctype in ("115", "magnet", "ed2k"):
            for item in merged.get(ctype) or []:
                if not isinstance(item, dict):
                    continue
                url = (item.get("url") or "").strip()
                if not url:
                    continue
                pwd = (item.get("password") or "").strip()
                if ctype == "115" and not pwd:
                    _, pwd = parse_115_share_code(url)
                candidates.append(
                    Candidate(
                        link_type=ctype,
                        url=url,
                        password=pwd,
                        title=(item.get("note") or item.get("work_title") or item.get("title") or "").strip(),
                        source="pansou",
                        published_at=str(item.get("datetime") or ""),
                    )
                )
    elif isinstance(root, dict) and isinstance(root.get("results"), list):
        for item in root["results"]:
            if not isinstance(item, dict):
                continue
            for lnk in item.get("links") or []:
                if not isinstance(lnk, dict):
                    continue
                ctype = (lnk.get("type") or "").lower()
                if ctype not in ("115", "magnet", "ed2k"):
                    continue
                url = (lnk.get("url") or "").strip()
                if not url:
                    continue
                pwd = (lnk.get("password") or "").strip()
                if ctype == "115" and not pwd:
                    _, pwd = parse_115_share_code(url)
                candidates.append(
                    Candidate(
                        link_type=ctype,
                        url=url,
                        password=pwd,
                        title=(item.get("title") or "").strip(),
                        source="pansou",
                        published_at=str(item.get("datetime") or ""),
                    )
                )
    return candidates


# ---------------------------------------------------------------------------
# Telegram public channel crawler + 4-level display name extraction
# ---------------------------------------------------------------------------


def is_expected_tg_channel_url(final_url: str, channel: str) -> bool:
    """Verify final redirected URL still belongs to ``t.me/(s/)?<channel>``."""
    ch = (channel or "").strip().lstrip("@").split("/")[-1].lower()
    if not ch or not final_url:
        return False
    parsed = urlparse(str(final_url))
    host = (parsed.hostname or "").lower()
    if host not in ("t.me", "telegram.me"):
        return False
    path = parsed.path.strip("/").lower()
    return path in (ch, f"s/{ch}")


def parse_tg_channel_display_name(html_text: str, channel: str = "") -> str:
    """4-level TG channel title extractor with placeholder rejection (115-media-hub style)."""
    ch = (channel or "").strip().lstrip("@").split("/")[-1]
    ch_low = ch.lower()
    src = str(html_text or "")
    for pat in TG_CHANNEL_TITLE_REGEXES:
        m = pat.search(src)
        if not m:
            continue
        raw = RE_HTML_TAG.sub("", m.group(1))
        title = html.unescape(raw).replace("\u00a0", " ")
        # Strip leading/trailing decorative emojis while preserving core channel name
        title = re.sub(r"^[\s\U00010000-\U0010ffff\u2600-\u27BF\uFE0F\u200D]+", "", title)
        title = re.sub(r"[\s\U00010000-\U0010ffff\u2600-\u27BF\uFE0F\u200D]+$", "", title)
        title = re.sub(r"\s+", " ", title).strip()
        title = re.sub(r"\s*[-–|]\s*Telegram\s*$", "", title, flags=re.I).strip()
        if not title:
            continue
        low = title.lower()
        if low in ("telegram", "telegram messenger"):
            continue
        if ch_low and low in (
            f"telegram: contact @{ch_low}",
            f"telegram: view @{ch_low}",
            f"@{ch_low}",
            ch_low,
        ):
            continue
        # Trim overlong channel suffix ads cleanly
        return title[:40].strip()
    return ""


def parse_tg_channel_html(html_text: str, channel: str, *, keyword: str = "") -> tuple[list[Candidate], int]:
    """Parse ``https://t.me/s/<channel>`` HTML and return ``(candidates, max_msg_id)``."""
    kw_lower = keyword.strip().lower()
    max_id = 0
    found: list[Candidate] = []
    text = html_text or ""
    posts = list(RE_TG_POST.finditer(text))
    for i, pm in enumerate(posts):
        msg_id = int(pm.group(2))
        if msg_id > max_id:
            max_id = msg_id
        block_end = posts[i + 1].start() if i + 1 < len(posts) else len(text)
        block = text[pm.start() : block_end]
        tm = RE_TG_TEXT.search(block) or RE_TG_CAPTION.search(block)
        if not tm:
            continue
        raw_body = tm.group(1).replace("<br/>", "\n").replace("<br>", "\n")
        hrefs = re.findall(r'href="(https?://[^"]+)"', raw_body, re.I)
        plain = html.unescape(RE_HTML_TAG.sub("", raw_body)).strip()
        if kw_lower and kw_lower not in plain.lower():
            continue
        im = RE_TG_PHOTO.search(block)
        image_url = html.unescape(im.group(1)) if im else ""
        combined = plain + ("\n" + "\n".join(hrefs) if hrefs else "")
        cands = extract_candidates_from_text(combined, source=f"tg:{channel}")
        lines = [ln.strip() for ln in plain.splitlines() if ln.strip()]
        if cands and lines:
            head = _pick_best_display_line(plain)
            extra = [
                ln for ln in lines[:5]
                if ln != head and any(k in ln for k in ("质量", "文件", "大小", "第", "集", "季", "4K", "1080", "2160", "动漫", "真人"))
            ][:2]
            rich = (head + (" · " + " · ".join(extra) if extra else ""))[:120]
            for c in cands:
                c.title = rich
        if image_url:
            for c in cands:
                c.image_url = image_url
        found.extend(cands)
    return found, max_id


def _is_retryable_tg_error(exc: Exception) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in (408, 425, 429, 500, 502, 503, 504)
    if isinstance(exc, (httpx.TimeoutException, httpx.ConnectError, httpx.RemoteProtocolError, httpx.ReadError)):
        return True
    msg = str(exc).lower()
    return any(k in msg for k in ("timed out", "connection reset", "eof", "ssl", "temporarily unavailable"))


async def fetch_tg_channel_with_meta(
    client: httpx.AsyncClient,
    channel: str,
    *,
    keyword: str = "",
    after_msg_id: int = 0,
    retries: int = 2,
) -> tuple[list[Candidate], int, str]:
    """Fetch public Telegram channel via ``t.me/s/<channel>`` with retries and display name extraction."""
    ch = channel.strip().lstrip("@").split("/")[-1]
    if not ch:
        return [], after_msg_id, ""
    if after_msg_id > 0:
        url = f"https://t.me/s/{quote(ch)}?after={after_msg_id}"
        filter_kw = keyword
    elif keyword.strip():
        url = f"https://t.me/s/{quote(ch)}?q={quote(keyword.strip())}"
        filter_kw = ""
    else:
        url = f"https://t.me/s/{quote(ch)}"
        filter_kw = ""

    resp: httpx.Response | None = None
    last_exc: Exception | None = None
    attempts = max(1, min(3, int(retries)))
    for attempt in range(1, attempts + 1):
        try:
            resp = await client.get(
                url,
                headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"},
                timeout=20.0,
                follow_redirects=True,
            )
            resp.raise_for_status()
            break
        except Exception as exc:
            last_exc = exc
            if attempt >= attempts or not _is_retryable_tg_error(exc):
                raise
            await asyncio.sleep(0.6 * attempt)

    assert resp is not None
    final_url = str(resp.url) if getattr(resp, "url", None) else url
    display_name = ""
    if is_expected_tg_channel_url(final_url, ch):
        display_name = parse_tg_channel_display_name(resp.text, ch)
    candidates, max_id = parse_tg_channel_html(resp.text, ch, keyword=filter_kw)
    return candidates, max(after_msg_id, max_id), display_name


async def fetch_tg_channel(
    client: httpx.AsyncClient,
    channel: str,
    *,
    keyword: str = "",
    after_msg_id: int = 0,
) -> tuple[list[Candidate], int]:
    """Backward-compatible wrapper returning ``(candidates, max_msg_id)``."""
    cands, new_id, _ = await fetch_tg_channel_with_meta(
        client, channel, keyword=keyword, after_msg_id=after_msg_id, retries=1
    )
    return cands, new_id


async def test_tg_proxy_latency(
    client: httpx.AsyncClient,
    *,
    channel: str = "telegram",
    using_proxy: bool = False,
) -> dict[str, Any]:
    """Test Telegram reachability & latency with proxy/direct diagnostics."""
    ch = (channel or "telegram").strip().lstrip("@").split("/")[-1] or "telegram"
    url = f"https://t.me/s/{quote(ch)}"
    t0 = time.perf_counter()
    try:
        resp = await client.get(
            url,
            headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"},
            timeout=15.0,
            follow_redirects=True,
        )
        resp.raise_for_status()
    except Exception as exc:
        if ((isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 404) or
                (isinstance(exc, ProviderError) and str(exc) in ("拒绝非公开频道跳转", "HTTP 404"))):
            raise ProviderError("TG 频道未公开或用户名无效，请核对公开频道用户名") from None
        mode = "代理" if using_proxy else "直连"
        hint = "请检查 TG 代理地址是否可达" if using_proxy else "国内网络请在设置中填写 TG 独立代理"
        raise ProviderError(f"TG {mode}连通失败，{hint}") from None

    latency_ms = max(1, int(round((time.perf_counter() - t0) * 1000)))
    final_url = str(resp.url) if getattr(resp, "url", None) else url
    if not is_expected_tg_channel_url(final_url, ch):
        raise ProviderError("TG 频道未公开或用户名无效，请核对公开频道用户名")
    post_count = len(RE_TG_POST.findall(resp.text or ""))
    display_name = parse_tg_channel_display_name(resp.text or "", ch)
    return {
        "ok": True,
        "mode": "proxy" if using_proxy else "direct",
        "using_proxy": using_proxy,
        "channel": ch,
        "display_name": display_name,
        "channel_title": display_name,
        "latency_ms": latency_ms,
        "post_count": post_count,
        "message": f"TG {'代理' if using_proxy else '直连'}连通正常，延迟 {latency_ms} ms（识别到 {post_count} 条帖子）",
    }


# ---------------------------------------------------------------------------
# 115 public share pre-check (no cookie required)
# ---------------------------------------------------------------------------


async def check_115_share_snap(
    client: httpx.AsyncClient,
    share_url: str,
    password: str = "",
    *, expand: bool = False, cid: str = "", offset: int = 0,
) -> ShareSnapResult:
    """Unauthenticated 115 ``share/snap`` pre-check (also used for Defense 3 & title fallback)."""
    code, parsed_pwd = parse_115_share_code(share_url)
    pwd = (password or parsed_pwd).strip()
    if not code:
        return ShareSnapResult(available=False)
    try:
        resp = await client.get(
            "https://webapi.115.com/share/snap",
            params={"share_code": code, "receive_code": pwd, "offset": offset, "limit": 200, "cid": cid},
            headers={"User-Agent": "Mozilla/5.0", "Referer": "https://115.com/"},
            timeout=15.0,
        )
        if resp.status_code != 200:
            return ShareSnapResult(available=False)
        body = resp.json() or {}
        if not body.get("state"):
            return ShareSnapResult(available=False)
        data = body.get("data") or {}
        items = data.get("list") or []
        shareinfo = data.get("shareinfo") if isinstance(data.get("shareinfo"), dict) else {}
        share_title = str(shareinfo.get("share_title") or "").strip()
        names = sorted(
            f"{it.get('n', '')}:{it.get('s', 0)}:{it.get('cid', '')}"
            for it in items
            if isinstance(it, dict)
        )
        count = int(data.get("count") or len(items))
        fp = hashlib.sha1(f"{count}|".encode() + "\n".join(names).encode("utf-8")).hexdigest()
        norm_items = [
            {
                "name": str(it.get("n") or ""),
                "size": int(it.get("s") or 0),
                "is_dir": not bool(it.get("fid")),
                "cid": str(it.get("cid") or ""),
                "fid": str(it.get("fid") or ""),
            }
            for it in items
            if isinstance(it, dict)
        ]
        result = ShareSnapResult(
            available=True,
            file_count=count,
            fingerprint=fp,
            file_names=[it["name"] for it in norm_items if it["name"]],
            share_title=share_title,
            items=norm_items,
        )
        if expand:
            queue = [(result, "", "", 0)]
            seen, flattened = set(), []
            # Bound remote traversal even for cyclic or very large public shares.
            for _ in range(12):
                if not queue:
                    break
                page, parent, prefix, start = queue.pop(0)
                if page is None:
                    page = await check_115_share_snap(client, share_url, password, cid=parent, offset=start)
                if not page.available:
                    result.partial = True
                    continue
                for item in page.items:
                    path = posixpath.join(prefix, item["name"])
                    if item["is_dir"]:
                        child = item["cid"]
                        if child and child not in seen:
                            seen.add(child)
                            queue.append((None, child, path, 0))
                        else:
                            result.partial = True
                    else:
                        flattened.append(dict(item, path=path))
                if start + len(page.items) < page.file_count:
                    if page.items:
                        queue.append((None, parent, prefix, start + len(page.items)))
                    else:
                        result.partial = True
            result.partial |= bool(queue)
            result.items = flattened
        return result
    except Exception:
        return ShareSnapResult(available=False)


# ---------------------------------------------------------------------------
# Media filtering, episode parsing & clean naming
# ---------------------------------------------------------------------------


def is_ad_or_archive(filename: str, size: int, *, kind: str = "tv") -> bool:
    """Return True if file should be ignored (archive, tiny ad/sample video, or non-media)."""
    ext = posixpath.splitext(filename)[1].lower()
    if ext in ARCHIVE_EXTS:
        return True
    if ext in SUBTITLE_EXTS:
        return False
    if ext not in VIDEO_EXTS:
        return True
    lower = filename.lower()
    if any(k in lower for k in AD_KEYWORDS):
        return True
    threshold = MIN_MOVIE_BYTES if kind == "movie" else MIN_TV_BYTES
    if size > 0 and size < threshold:
        return True
    return False


def parse_season_episode(full_path: str, *, default_season: int = 1) -> tuple[int, int] | None:
    """Extract ``(season, episode)`` from a video path/filename."""
    name = posixpath.basename(full_path)
    parent = posixpath.basename(posixpath.dirname(full_path))

    for pat in (RE_SXXEXX, RE_CN_SE):
        m = pat.search(name)
        if m:
            return int(m.group(1)), int(m.group(2))

    season = default_season
    sm = RE_SEASON_DIR.search(parent)
    if sm:
        season = int(sm.group(1))

    # Plain numbered files are common inside season folders. Do not infer a
    # number from a year, resolution or an arbitrary substring of a title.
    numbered = re.fullmatch(r"(\d{1,3})(?:[._-](?:chs|cht|eng|zh|简中|繁中))?", posixpath.splitext(name)[0], re.I)
    if numbered and int(numbered[1]) > 0:
        return season, int(numbered[1])
    for pat in (RE_CN_EP, RE_EP_ONLY, RE_BRACKET_EP):
        m = pat.search(name)
        if m:
            ep = int(m.group(1))
            if 1 <= ep <= 1999:
                return season, ep
    return None


def sanitize_filename(name: str) -> str:
    return re.sub(r'[\\/:*?"<>|]+', " ", (name or "").strip()).strip()


def format_target_filename(
    title: str,
    year: int | None,
    ext: str,
    *,
    kind: str = "tv",
    season: int | None = None,
    episode: int | None = None,
) -> str:
    safe_title = sanitize_filename(title) or "Untitled"
    year_part = f" ({year})" if year else ""
    if kind == "tv" and season is not None and episode is not None:
        return f"{safe_title}{year_part} - S{season:02d}E{episode:02d}{ext.lower()}"
    return f"{safe_title}{year_part}{ext.lower()}"


async def receive_115_share_via_cookie(
    client: httpx.AsyncClient,
    share_url: str,
    password: str,
    target_cid: str,
    cookie: str,
    *,
    staging_rel_path: str = "",
) -> int:
    """Transfer a 115 share link into ``target_cid`` via 115 webapi using Cookie (for 115open fallback)."""
    code, parsed_pwd = parse_115_share_code(share_url)
    pwd = (password or parsed_pwd).strip()
    if not code:
        raise RuntimeError("无法解析 115 分享码")
    ck = (cookie or "").strip()
    if not ck:
        raise RuntimeError("未配置 115 Cookie")

    headers = {
        "Cookie": ck,
        "Referer": "https://115.com/",
        "Origin": "https://115.com",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
    }

    cid = (target_cid or "").strip()
    if not cid.isdigit():
        if not staging_rel_path:
            raise RuntimeError(f"无法获取暂存目录 115 CID (id={target_cid!r})")
        r_id = await client.get(
            "https://webapi.115.com/files/getid",
            params={"path": staging_rel_path},
            headers=headers,
            timeout=20.0,
        )
        r_id.raise_for_status()
        d_id = r_id.json() or {}
        cid = str(d_id.get("id") or "").strip()
        if not cid or not cid.isdigit() or cid == "0":
            raise RuntimeError(f"115 Cookie 获取暂存目录 CID 失败: {d_id.get('error') or d_id}")

    snap_resp = await client.get(
        "https://webapi.115.com/share/snap",
        params={"share_code": code, "receive_code": pwd, "offset": 0, "limit": 500, "cid": ""},
        headers=headers,
        timeout=20.0,
    )
    snap_resp.raise_for_status()
    snap_data = snap_resp.json() or {}
    if not snap_data.get("state"):
        raise RuntimeError(f"读取 115 分享快照失败: {snap_data.get('error') or snap_data.get('errno') or '未知错误'}")
    items = (snap_data.get("data") or {}).get("list") or []
    file_ids = [str(it.get("fid") or it.get("cid")) for it in items if (it.get("cid") or it.get("fid"))]

    recv_resp = await client.post(
        "https://webapi.115.com/share/receive",
        data={
            "share_code": code,
            "receive_code": pwd,
            "cid": cid,
            "file_id": ",".join(file_ids) if file_ids else "0",
        },
        headers=headers,
        timeout=25.0,
    )
    recv_resp.raise_for_status()
    recv_data = recv_resp.json() or {}
    if not recv_data.get("state"):
        err_msg = recv_data.get("error") or f"errno={recv_data.get('errno')}"
        raise RuntimeError(f"115 Cookie 转存分享失败: {err_msg}")
    return len(file_ids)


# ---------------------------------------------------------------------------
# 115 QR code login (qrcodeapi.115.com)
# ---------------------------------------------------------------------------

QR_115_APPS = ("wechatmini", "alipaymini", "tv", "web", "qandroid", "harmony")
_QR_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"


async def qr_115_start(client: httpx.AsyncClient, app: str = "wechatmini") -> dict[str, Any]:
    """Request a 115 login QR token and fetch its PNG image as a data URL."""
    app_id = app if app in QR_115_APPS else "wechatmini"
    resp = await client.get(
        f"https://qrcodeapi.115.com/api/1.0/{app_id}/1.0/token/",
        headers={"User-Agent": _QR_UA},
        timeout=20.0,
    )
    resp.raise_for_status()
    data = (resp.json() or {}).get("data") or {}
    uid = str(data.get("uid") or "").strip()
    if not uid:
        raise RuntimeError("115 未返回登录二维码，请稍后重试")

    png_resp = await client.get(
        f"https://qrcodeapi.115.com/api/1.0/{app_id}/1.0/qrcode",
        params={"uid": uid},
        headers={"User-Agent": _QR_UA},
        timeout=20.0,
    )
    png_resp.raise_for_status()
    b64 = base64.b64encode(png_resp.content).decode("ascii")
    return {
        "uid": uid,
        "time": data.get("time"),
        "sign": data.get("sign"),
        "app": app_id,
        "png_data_url": f"data:image/png;base64,{b64}",
    }


async def qr_115_status(client: httpx.AsyncClient, uid: str, time_val: Any, sign: Any) -> int | None:
    """Poll 115 QR status: 0=wait, 1=scanned, 2=confirmed, -1=expired, -2=cancelled, None=timeout."""
    params = {"uid": uid}
    if time_val is not None:
        params["time"] = time_val
    if sign is not None:
        params["sign"] = sign
    try:
        resp = await client.get(
            "https://qrcodeapi.115.com/get/status/",
            params=params,
            headers={"User-Agent": _QR_UA},
            timeout=10.0,
        )
        resp.raise_for_status()
        status_val = ((resp.json() or {}).get("data") or {}).get("status")
        return int(status_val) if status_val is not None else 0
    except httpx.TimeoutException:
        return None


async def qr_115_finish(client: httpx.AsyncClient, app: str, uid: str) -> str:
    """Exchange a confirmed QR uid for a 115 Cookie string."""
    app_id = app if app in QR_115_APPS else "wechatmini"
    resp = await client.post(
        f"https://qrcodeapi.115.com/app/1.0/{app_id}/1.0/login/qrcode/",
        data={"account": uid},
        headers={"User-Agent": _QR_UA},
        timeout=20.0,
    )
    resp.raise_for_status()
    payload = resp.json() or {}
    raw = ((payload.get("data") or {}).get("cookie") or {})
    if not isinstance(raw, dict) or not raw:
        raise RuntimeError(f"115 扫码确认失败: {payload.get('message') or payload.get('error') or '未返回 Cookie'}")
    keep = ("UID", "CID", "SEID", "KID")
    parts = [f"{k}={raw[k]}" for k in keep if raw.get(k)]
    if not parts:
        parts = [f"{k}={v}" for k, v in raw.items() if v]
    return "; ".join(parts)
