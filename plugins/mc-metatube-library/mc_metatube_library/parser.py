"""番号解析与文件名清洗（纯函数，零外部依赖）。

覆盖规则（按优先级）：
1. FC2-PPV (FC2-PPV-1234567 / FC2-1234567)
2. Tokyo-Hot (n0123 / k1234 / cz123 / red123 / se123)
3. Caribbeancom / CaribbeancomPR (012345-678)
4. 一本道 1pondo (012345_678)
5. Heyzo (HEYZO-1234)
6. 10musume / Pacopacomama (10musume-012345_01)
7. 特殊前缀数字番 (259LUXU-1234 / 300MIUM-789 / 200GANA-2345 / T28-123 / S2MBD-012 / 3DSVR-0123 等)
8. 标准有码番号 (ABC-123 / 无横杠补全 SSIS001 -> SSIS-001)

同步提取附属标签：
- 分卷多碟：CD1 / CD2 / Part1 / Disc1 / -A / -B
- 中文字幕 / 破解 / 无码：-C / -UC / -U / 中字 / 无码 / 破解 / 流出
- 严格黑名单过滤分辨率与编码噪音，绝不误认 1080P / X264 / H265 / HEVC / MP4。
"""

from __future__ import annotations

import os
import posixpath
import re
from dataclasses import dataclass
from typing import Optional, Tuple

VIDEO_EXTENSIONS = frozenset(
    {
        ".mp4",
        ".mkv",
        ".avi",
        ".wmv",
        ".mov",
        ".flv",
        ".ts",
        ".m2ts",
        ".rmvb",
        ".webm",
        ".mpg",
        ".mpeg",
        ".m4v",
        ".strm",
    }
)

# 严禁被误判为番号前缀的编码/格式/分辨率/通用噪音词
PREFIX_BLACKLIST = frozenset(
    {
        "MP4",
        "MKV",
        "AVI",
        "WMV",
        "MOV",
        "FLV",
        "RMVB",
        "WEBM",
        "M2TS",
        "MPEG",
        "STRM",
        "H264",
        "H265",
        "X264",
        "X265",
        "HEVC",
        "AVC",
        "AV1",
        "VP9",
        "XVID",
        "DIVX",
        "AAC",
        "AC3",
        "EAC3",
        "DTS",
        "FLAC",
        "PCM",
        "MP3",
        "DDP",
        "FPS",
        "HDR",
        "HDR10",
        "SDR",
        "DV",
        "UHD",
        "FHD",
        "QHD",
        "HD",
        "SD",
        "BD",
        "BDRIP",
        "BLURAY",
        "WEBDL",
        "WEBRIP",
        "REMUX",
        "DVDRIP",
        "DVD",
        "ISO",
        "CD",
        "DISC",
        "DISK",
        "PART",
        "EP",
        "BIT",
        "10BIT",
        "8BIT",
        "SUB",
        "CHS",
        "CHT",
        "JPN",
        "ENG",
        "RAW",
        "VBR",
        "CBR",
        "PRO",
        "MAX",
        "PLUS",
        "VIP",
        "NEW",
        "TOP",
        "HOT",
        "WWW",
        "COM",
        "NET",
        "ORG",
        "HTTP",
        "HTTPS",
        "FTP",
        "UNCENSORED",
        "LEAKED",
        "CHINESE",
        "FULL",
        "SAMPLE",
        "TRAILER",
        "PREVIEW",
        "VIDEO",
        "MOVIE",
        "CLIP",
        "TEST",
        "TEMP",
        "BACKUP",
        "DATA",
        "FILE",
        "PART",
        "VOL",
        "SEASON",
        "EPISODE",
        "HHD800",
        "SIS001",
        "THZ",
        "SEHUATANG",
        "JAVDB",
        "JAVBUS",
        "JAVLIB",
        "FHD",
        "4K2",
    }
)

# 域名 / 广告前缀剥离
_AD_PREFIX_RE = re.compile(
    r"(?i)(?:"
    r"\[[^\]]*(?:\.com|\.net|\.org|\.tv|\.la|\.me|\.cc|\.xyz|\.pw|\.top|\.vip|\.club|thz|98t|sehuatang|sis001|hhd800|jav|4k2|2048|bt)[^\]]*\]"
    r"|\([^\)]*(?:\.com|\.net|\.org|\.tv|\.la|\.me|\.cc)[^\)]*\)"
    r"|(?:https?://)?(?:www\.)?[a-z0-9-]{2,30}\.(?:com|net|org|tv|la|me|cc|xyz|pw|top|vip|club|info|cn)\s*[@\-_\s]*"
    r"|(?:hhd800|sis001|4k2|98t|thz|2048|sehuatang|javdb|javbus)\s*[@\-_]+"
    r")"
)

# 分辨率/编码噪音剥离
_NOISE_RE = re.compile(
    r"(?i)(?<![A-Z0-9])(?:"
    r"2160p|1080p|720p|480p|360p|4k|8k|uhd|fhd|"
    r"x264|x265|h\.?264|h\.?265|hevc|avc|av1|vp9|10bit|8bit|"
    r"60fps|30fps|hdr10\+?|dolby\s*vision|web[-_\s]?dl|webrip|bdrip|remux|bluray|"
    r"aac\d*(?:\.\d)?|flac|dts(?:-hd)?|ac3|ddp\d*(?:\.\d)?|"
    r"ch[-_\s]?sub|subbed|english\s*sub|chinese\s*sub"
    r")(?![A-Z0-9])"
)

# 标签检测
_CSUB_RE = re.compile(
    r"(?i)(?:[-_\s\.\[\(](?:uc|cu|c|ch|chs|cht|csub|sub)(?=$|[-_\s\.\]\)]|cd\d|part\d)"
    r"|中文(?:字幕)?|中字|繁中|简中|字幕版)"
)
_UNCENSORED_RE = re.compile(
    r"(?i)(?:[-_\s\.\[\(](?:uc|cu|u|uncensored|leaked|leak|hack|cracked)(?=$|[-_\s\.\]\)]|cd\d|part\d)"
    r"|无码|無碼|破解|流出|步兵)"
)
_CRACKED_RE = re.compile(
    r"(?i)(?:[-_\s\.\[\(](?:uc|cu|hack|cracked|leak|leaked)(?=$|[-_\s\.\]\)]|cd\d|part\d)|破解|流出)"
)

# 分卷提取（必须在提取番号前识别，但避免伤及主干）
_PART_EXPLICIT_RE = re.compile(
    r"(?i)(?:[-_\s\.\[\(]|\b)(?:cd|part|disc|disk)[-_\s]?0?([1-9])(?=$|[-_\s\.\]\)]|_c\b|-c\b|-uc\b)"
)
_PART_LETTER_RE = re.compile(r"(?i)(?<=[\d])[-_]([A-D])(?=$|[-_\s\.]*(?:c|uc|u)?$)")

# 番号规则（严格顺序）
_FC2_RE = re.compile(r"(?i)(?<![A-Z0-9])FC2[-_\s]*(?:PPV[-_\s]*)?(\d{5,8})(?!\d)")
_HEYZO_RE = re.compile(r"(?i)(?<![A-Z0-9])HEYZO[-_\s]*(\d{4})(?!\d)")
_TOKYO_HOT_PREFIXED_RE = re.compile(
    r"(?i)(?:tokyo[-_\s]?hot[-_\s]*)(n\d{4}|k\d{4}|cz\d{3}|red\d{3}|se\d{3})(?!\d)"
)
_TOKYO_HOT_BARE_RE = re.compile(
    r"(?i)(?<![A-Z0-9])(n\d{4}|k\d{4})(?=$|[-_\s\.])"
)
_CARIB_PREFIXED_RE = re.compile(
    r"(?i)(?:caribbeancom(?:pr)?|carib(?:pr)?)[-_\s]*(\d{6})[-_](\d{2,3})(?!\d)"
)
_1PONDO_PREFIXED_RE = re.compile(
    r"(?i)(?:1pondo|1pon|一本道)[-_\s]*(\d{6})[-_](\d{3})(?!\d)"
)
_10MUSUME_PREFIXED_RE = re.compile(
    r"(?i)(?:10musume|pacopacomama|paco|天然むすめ)[-_\s]*(\d{6})[-_](\d{2,3})(?!\d)"
)
# 日期型无码：MMDDYY-NNN (加勒比) vs MMDDYY_NNN (一本道)
_DATE_HYPHEN_RE = re.compile(r"(?<![A-Z0-9])(\d{6})-(\d{3})(?!\d)")
_DATE_UNDERSCORE_RE = re.compile(r"(?<![A-Z0-9])(\d{6})_(\d{2,3})(?!\d)")

# 特殊数字开头前缀番号：259LUXU-1234 / 300MIUM-789 / 200GANA-2345 / 3DSVR-0123 / 1000GIRI-001
_NUM_ALPHA_RE = re.compile(
    r"(?i)(?<![A-Z0-9])(\d{1,4}[A-Z]{2,6})[-_\s]?(\d{3,5})(?!\d)"
)
# 特殊混合字母数字前缀：T28-123 / S2MBD-012 / MKBD-S123 / C0930-ki210101 / H4610-ori1234 / M2G-001
_SPECIAL_MIX_RE = re.compile(
    r"(?i)(?<![A-Z0-9])(T28|S2M|S2MBD|M2G|MKBD|KBD|CW3D2BD|LAFBD|CWPBD|SMBD|SKYHD|MCBD|C0930|H0930|H4610)[-_\s]?([A-Z]{0,4}\d{2,6})(?!\d)"
)
# 标准有码（带分隔符）：ABC-123 / SSIS_001 / ABP 123 / IPZZ-0012
_STD_SEP_RE = re.compile(r"(?i)(?<![A-Z0-9])([A-Z]{2,6})[-_\s](\d{2,6})(?!\d)")
# 标准有码（无分隔符自动补横杠）：SSIS001 -> SSIS-001
_STD_JOINED_RE = re.compile(r"(?i)(?<![A-Z0-9])([A-Z]{2,6})(\d{3,5})(?![A-Z0-9])")


@dataclass(frozen=True)
class ParsedCode:
    raw_code: Optional[str] = None
    norm_code: Optional[str] = None
    category: str = "unknown"  # fc2 | tokyo_hot | caribbeancom | 1pondo | heyzo | 10musume | special | standard | unknown
    part_index: Optional[int] = None
    has_csub: bool = False
    is_uncensored: bool = False
    is_cracked: bool = False
    confidence: float = 0.0

    @property
    def matched(self) -> bool:
        return bool(self.norm_code)


def _strip_video_ext(name: str) -> str:
    stem, ext = posixpath.splitext(name.strip())
    if ext.lower() in VIDEO_EXTENSIONS:
        return stem
    return name.strip()


def _valid_yymmdd_or_mmddyy(six: str) -> bool:
    if len(six) != 6 or not six.isdigit():
        return False
    a, b, c = int(six[0:2]), int(six[2:4]), int(six[4:6])
    # MMDDYY
    if 1 <= a <= 12 and 1 <= b <= 31:
        return True
    # YYMMDD
    if 1 <= b <= 12 and 1 <= c <= 31:
        return True
    return False


def _extract_part_and_tags(text: str) -> Tuple[str, Optional[int], bool, bool, bool]:
    has_csub = bool(_CSUB_RE.search(text))
    is_uncensored = bool(_UNCENSORED_RE.search(text))
    is_cracked = bool(_CRACKED_RE.search(text))

    part_index: Optional[int] = None
    cleaned = text

    m_part = _PART_EXPLICIT_RE.search(cleaned)
    if m_part:
        part_index = int(m_part.group(1))
        cleaned = cleaned[: m_part.start()] + " " + cleaned[m_part.end() :]
    else:
        # 仅在尾部有明确 -A / -B / -C / -D 时（注意避开 -C 中字标记：-C 优先识别为中字而非分卷 3）
        m_let = _PART_LETTER_RE.search(cleaned)
        if m_let:
            letter = m_let.group(1).upper()
            if letter in ("A", "B", "D"):
                part_index = {"A": 1, "B": 2, "D": 4}[letter]
                cleaned = cleaned[: m_let.start()] + cleaned[m_let.end() :]

    return cleaned, part_index, has_csub, is_uncensored, is_cracked


def _clean_for_matching(stem: str) -> str:
    s = _AD_PREFIX_RE.sub(" ", stem)
    s = _NOISE_RE.sub(" ", s)
    # 剥离尾部 -C / -UC / -U 后缀，防止干扰无横杠或特殊规则
    s = re.sub(r"(?i)[-_](?:uc|cu|c|u)(?=$|[\s\.\-\[\(])", " ", s)
    s = re.sub(r"[\[\]\(\)（）【】{}]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _match_code_in_text(cleaned: str) -> Tuple[Optional[str], Optional[str], str, float]:
    # 1. FC2-PPV
    m = _FC2_RE.search(cleaned)
    if m:
        digits = m.group(1)
        return m.group(0), f"FC2-PPV-{digits}", "fc2", 0.99

    # 2. Heyzo
    m = _HEYZO_RE.search(cleaned)
    if m:
        return m.group(0), f"HEYZO-{m.group(1)}", "heyzo", 0.99

    # 3. 10musume / Pacopacomama
    m = _10MUSUME_PREFIXED_RE.search(cleaned)
    if m and _valid_yymmdd_or_mmddyy(m.group(1)):
        return m.group(0), f"{m.group(1)}_{m.group(2)}", "10musume", 0.98

    # 4. Caribbeancom prefixed
    m = _CARIB_PREFIXED_RE.search(cleaned)
    if m and _valid_yymmdd_or_mmddyy(m.group(1)):
        return m.group(0), f"{m.group(1)}-{m.group(2)}", "caribbeancom", 0.98

    # 5. 1pondo prefixed
    m = _1PONDO_PREFIXED_RE.search(cleaned)
    if m and _valid_yymmdd_or_mmddyy(m.group(1)):
        return m.group(0), f"{m.group(1)}_{m.group(2)}", "1pondo", 0.98

    # 6. Tokyo-Hot prefixed
    m = _TOKYO_HOT_PREFIXED_RE.search(cleaned)
    if m:
        return m.group(0), m.group(1).lower(), "tokyo_hot", 0.97

    # 7. Date-based uncensored (Caribbeancom 012345-678 / 1Pondo 012345_678)
    m = _DATE_HYPHEN_RE.search(cleaned)
    if m and _valid_yymmdd_or_mmddyy(m.group(1)):
        return m.group(0), f"{m.group(1)}-{m.group(2)}", "caribbeancom", 0.95

    m = _DATE_UNDERSCORE_RE.search(cleaned)
    if m and _valid_yymmdd_or_mmddyy(m.group(1)):
        return m.group(0), f"{m.group(1)}_{m.group(2)}", "1pondo", 0.95

    # 8. Special mixed prefixes (T28-123 / S2MBD-012 / C0930-ki210101 / H4610-ori1234)
    m = _SPECIAL_MIX_RE.search(cleaned)
    if m:
        prefix = m.group(1).upper()
        suffix = m.group(2)
        if prefix in ("C0930", "H0930", "H4610"):
            suffix = suffix.lower()
        else:
            suffix = suffix.upper()
        return m.group(0), f"{prefix}-{suffix}", "special", 0.96

    # 9. Digit-prefixed studio codes (259LUXU-1234 / 300MIUM-789 / 200GANA-2345 / 3DSVR-0123)
    for m in _NUM_ALPHA_RE.finditer(cleaned):
        prefix = m.group(1).upper()
        num = m.group(2)
        alpha_part = re.sub(r"^\d+", "", prefix)
        if alpha_part in PREFIX_BLACKLIST or prefix in PREFIX_BLACKLIST:
            continue
        # 避免匹配如 1080P-264 之类
        if prefix.endswith("P") and len(alpha_part) == 1:
            continue
        return m.group(0), f"{prefix}-{num}", "special", 0.95

    # 10. Standard hyphen/underscore/space separated code (ABC-123)
    for m in _STD_SEP_RE.finditer(cleaned):
        prefix = m.group(1).upper()
        num = m.group(2)
        if prefix in PREFIX_BLACKLIST:
            continue
        # 避免 S01-02 / E01-02 等剧集编号误匹配
        if re.fullmatch(r"[SE]", prefix):
            continue
        # 过滤年份如 HD-2024 / AV-2024 等
        if len(num) == 4 and 1990 <= int(num) <= 2035 and prefix in ("AV", "HD", "MV", "TV", "JP", "CN"):
            continue
        return m.group(0), f"{prefix}-{num}", "standard", 0.94

    # 11. Tokyo-Hot bare (n0123 / k1234)
    m = _TOKYO_HOT_BARE_RE.search(cleaned)
    if m:
        return m.group(0), m.group(1).lower(), "tokyo_hot", 0.88

    # 12. Standard unhyphenated fallback (SSIS001 -> SSIS-001)
    for m in _STD_JOINED_RE.finditer(cleaned):
        prefix = m.group(1).upper()
        num = m.group(2)
        if prefix in PREFIX_BLACKLIST:
            continue
        if f"{prefix}{num}" in PREFIX_BLACKLIST:
            continue
        # 防止年份后缀如 MOVIE2024 / VIDEO2025 / PART100
        if len(num) == 4 and 1990 <= int(num) <= 2035 and len(prefix) >= 4:
            continue
        return m.group(0), f"{prefix}-{num}", "standard", 0.85

    return None, None, "unknown", 0.0


def extract_code(filename: str, file_path: str = "") -> ParsedCode:
    """从文件名（必要时回退到父目录名）提取归一化番号与附属标签。"""
    base = posixpath.basename((filename or file_path or "").replace("\\", "/"))
    stem = _strip_video_ext(base)
    if not stem:
        return ParsedCode()

    stripped, part_index, has_csub, is_uncensored, is_cracked = _extract_part_and_tags(stem)
    cleaned = _clean_for_matching(stripped)
    raw_code, norm_code, category, conf = _match_code_in_text(cleaned)

    # 若文件名本身只有 cd1.mp4 / video.mkv 等通用名，尝试从直接父目录名提取番号
    if not norm_code and file_path:
        norm_path = file_path.replace("\\", "/")
        parent = posixpath.basename(posixpath.dirname(norm_path))
        if parent and parent not in (".", "/", ".movieclaw-cloud"):
            p_stripped, p_part, p_csub, p_unc, p_crk = _extract_part_and_tags(parent)
            p_cleaned = _clean_for_matching(p_stripped)
            raw_code, norm_code, category, conf = _match_code_in_text(p_cleaned)
            if norm_code:
                has_csub = has_csub or p_csub
                is_uncensored = is_uncensored or p_unc
                is_cracked = is_cracked or p_crk
                if part_index is None:
                    part_index = p_part
                conf = round(conf * 0.9, 2)

    if category in ("fc2", "tokyo_hot", "caribbeancom", "1pondo", "heyzo", "10musume"):
        is_uncensored = True

    return ParsedCode(
        raw_code=raw_code,
        norm_code=norm_code,
        category=category,
        part_index=part_index,
        has_csub=has_csub,
        is_uncensored=is_uncensored,
        is_cracked=is_cracked,
        confidence=conf,
    )


def normalize_manual_code(raw: str) -> Optional[str]:
    """将用户在界面手工输入的番号规范化（容忍带空格/大小写/无横杠）。"""
    text = (raw or "").strip()
    if not text:
        return None
    parsed = extract_code(text)
    if parsed.norm_code:
        return parsed.norm_code
    # 若用户输了非常规自定义编号，做最小清理返回大写
    compact = re.sub(r"\s+", "-", text).upper()
    compact = re.sub(r"[^A-Z0-9_-]", "", compact)
    return compact or None


def safe_work_id(norm_code: str) -> str:
    """将归一化番号转为安全存储/文件名键。"""
    s = re.sub(r"[^A-Za-z0-9_-]+", "_", (norm_code or "").strip().upper()).strip("_")
    return s or "UNKNOWN"
