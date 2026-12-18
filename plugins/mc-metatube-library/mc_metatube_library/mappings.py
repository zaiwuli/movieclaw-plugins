"""远程映射表客户端（女优别名归一 + 标签/类别清洗）。

设计约束（严格对齐 gfriends.py 与 MovieClaw 沙箱规范）：
- 严禁直接写本地宿主机磁盘，全部通过 MovieClaw `PLUGIN_FILES` IPC 读写 gzip 压缩缓存。
- 24h TTL + `If-None-Match` 304 复用 + 内存字典 O(1) 查询，网络异常优雅回退过期缓存或空映射。
- 零第三方新依赖：仅用标准库 `xml.etree.ElementTree` / `gzip` / `json` + 已有 `httpx`。
"""

from __future__ import annotations

import asyncio
import gzip
import json
import time
import xml.etree.ElementTree as ET
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import httpx

DEFAULT_ACTOR_MAPPING_URL = (
    "https://cdn.jsdelivr.net/gh/sqzw-x/mdcx@master/resources/mapping_table/mapping_actor.xml"
)
DEFAULT_GENRE_MAPPING_URL = (
    "https://cdn.jsdelivr.net/gh/sqzw-x/mdcx@master/resources/mapping_table/mapping_info.xml"
)
MAPPING_TTL_SECONDS = 86400
VALID_MAPPING_LANGS = ("zh_cn", "zh_tw", "jp")
_AMBIGUOUS_MARKERS = ("【誤認注意】", "【同名異人】")
_CACHE_FILENAMES = {
    "actor": "actor_mapping_v1.gz",
    "genre": "genre_mapping_v1.gz",
}


def normalize_mapping_lang(lang: str) -> str:
    val = str(lang or "").strip().lower()
    return val if val in VALID_MAPPING_LANGS else "zh_cn"


def _pick_target(attrib: Dict[str, str], lang: str) -> str:
    for key in (lang, "zh_cn", "zh_tw", "jp"):
        val = (attrib.get(key) or "").strip()
        if val:
            return val
    return ""


def parse_actor_mapping(raw: bytes, lang: str = "zh_cn") -> Dict[str, str]:
    """解析远程女优别名映射表（支持 XML 与 JSON），自动剔除多人共享的歧义 keyword。"""
    if not raw:
        return {}
    lang = normalize_mapping_lang(lang)
    text_bytes = raw.lstrip(b"\xef\xbb\xbf \t\r\n")
    if not text_bytes:
        return {}

    # JSON 格式（如 JavSP actress_alias.json: {"canonical": ["alias1", ...]} 或 {"alias": "canonical"}）
    if text_bytes[:1] == b"{":
        parsed = json.loads(text_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            return {}
        out: Dict[str, str] = {}
        for k, v in parsed.items():
            key = str(k or "").strip()
            if not key:
                continue
            if isinstance(v, list):
                for item in v:
                    alias = str(item or "").strip()
                    if alias and alias != key:
                        out[alias] = key
            elif isinstance(v, str):
                target = v.strip()
                if target and key != target:
                    out[key] = target
        return out

    # XML 格式（Jav-Actors-Mapping / MDCx mapping_actor.xml）
    root = ET.fromstring(text_bytes)
    primary_map: Dict[str, str] = {}
    kw_targets: Dict[str, Set[str]] = {}

    for elem in root.iter("a"):
        attrib = elem.attrib
        canonical = _pick_target(attrib, lang)
        if not canonical or any(m in canonical for m in _AMBIGUOUS_MARKERS):
            continue

        for attr_key in ("zh_cn", "zh_tw", "jp"):
            pname = (attrib.get(attr_key) or "").strip()
            if pname and not any(m in pname for m in _AMBIGUOUS_MARKERS):
                primary_map[pname] = canonical

        raw_kw = attrib.get("keyword") or ""
        for part in raw_kw.split(","):
            kw = part.strip()
            if not kw or any(m in kw for m in _AMBIGUOUS_MARKERS):
                continue
            kw_targets.setdefault(kw, set()).add(canonical)

    result: Dict[str, str] = {k: v for k, v in primary_map.items() if k != v}
    # 仅采纳只指向 1 位女优的 keyword，多人共享词自动丢弃以防错合并
    for kw, targets in kw_targets.items():
        if len(targets) == 1 and kw not in primary_map:
            target = next(iter(targets))
            if kw != target:
                result[kw] = target
    return result


def parse_genre_mapping(raw: bytes, lang: str = "zh_cn") -> Dict[str, str]:
    """解析远程标签/类别清洗表（mapping_info.xml 或 JSON）；映射值为 '删除' 表示剔除。"""
    if not raw:
        return {}
    lang = normalize_mapping_lang(lang)
    text_bytes = raw.lstrip(b"\xef\xbb\xbf \t\r\n")
    if not text_bytes:
        return {}

    if text_bytes[:1] == b"{":
        parsed = json.loads(text_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            return {}
        return {
            str(k).strip(): str(v).strip()
            for k, v in parsed.items()
            if str(k or "").strip() and str(v or "").strip()
        }

    root = ET.fromstring(text_bytes)
    result: Dict[str, str] = {}
    for elem in root.iter("a"):
        attrib = elem.attrib
        target = _pick_target(attrib, lang)
        if not target:
            continue
        for attr_key in ("zh_cn", "zh_tw", "jp"):
            name = (attrib.get(attr_key) or "").strip()
            if name and name != "删除":
                result[name] = target
        raw_kw = attrib.get("keyword") or ""
        for part in raw_kw.split(","):
            kw = part.strip()
            if kw and kw != "删除":
                result[kw] = target
    return result


def clean_genres(genres: Iterable[str], mapping: Dict[str, str]) -> List[str]:
    """按映射表归一标签并过滤标记为 '删除' 的垃圾标签，保持原有顺序去重。"""
    out: List[str] = []
    seen: Set[str] = set()
    for raw in genres or ():
        tag = str(raw or "").strip()
        if not tag:
            continue
        mapped = mapping.get(tag, tag).strip() if mapping else tag
        if not mapped or mapped == "删除":
            continue
        if mapped not in seen:
            seen.add(mapped)
            out.append(mapped)
    return out


class MappingClient:
    """管理远程映射表（actor / genre）的拉取、ETag 304、PLUGIN_FILES gzip 缓存与内存索引。"""

    def __init__(
        self,
        files: Any,
        storage: Any,
        *,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self._files = files
        self._storage = storage
        self._http_client = http_client
        self._locks: Dict[str, asyncio.Lock] = {
            "actor": asyncio.Lock(),
            "genre": asyncio.Lock(),
        }
        # kind -> (url, lang, loaded_at, mapping_dict)
        self._mem: Dict[str, Tuple[str, str, float, Dict[str, str]]] = {}

    def _cache_path(self, kind: str) -> str:
        return str(self._files.path("plugin", _CACHE_FILENAMES[kind]))

    async def _read_cache_bytes(self, kind: str) -> Optional[bytes]:
        path = self._cache_path(kind)
        try:
            fh = await self._files.open(path, "rb")
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            return None
        try:
            raw_gz = await asyncio.to_thread(fh.read)
        except OSError:
            return None
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass
        if not raw_gz:
            return None
        try:
            return await asyncio.to_thread(gzip.decompress, raw_gz)
        except Exception:
            return None

    async def _write_cache_bytes(self, kind: str, raw_bytes: bytes) -> None:
        path = self._cache_path(kind)
        tmp_path = f"{path}.tmp"
        gz_bytes = await asyncio.to_thread(gzip.compress, raw_bytes, 6)
        fh = await self._files.open(tmp_path, "wb")
        try:
            await asyncio.to_thread(fh.write, gz_bytes)
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass
        await self._files.rename(tmp_path, path)

    async def _get_mapping(
        self,
        kind: str,
        url: str,
        lang: str,
        *,
        proxy: str = "",
        timeout: float = 20.0,
        force_refresh: bool = False,
        allow_network: bool = True,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> Dict[str, str]:
        clean_url = str(url or "").strip()
        if not clean_url or not clean_url.startswith(("http://", "https://")):
            return {}
        norm_lang = normalize_mapping_lang(lang)
        parser = parse_actor_mapping if kind == "actor" else parse_genre_mapping

        now = time.time()
        cached = self._mem.get(kind)
        if (
            not force_refresh
            and cached is not None
            and cached[0] == clean_url
            and cached[1] == norm_lang
            and (not allow_network or (now - cached[2]) < MAPPING_TTL_SECONDS)
        ):
            return cached[3]

        async with self._locks[kind]:
            now = time.time()
            cached = self._mem.get(kind)
            if (
                not force_refresh
                and cached is not None
                and cached[0] == clean_url
                and cached[1] == norm_lang
                and (not allow_network or (now - cached[2]) < MAPPING_TTL_SECONDS)
            ):
                return cached[3]

            meta = await self._storage.get_mapping_meta(kind)
            meta_url = str(meta.get("url") or "").strip()
            meta_fetched_at = int(meta.get("fetched_at") or 0)
            meta_etag = str(meta.get("etag") or "")

            # 1. 优先命中本地 PLUGIN_FILES gzip 缓存（非阻塞模式允许先用过期缓存，不阻断启动）
            if not force_refresh and meta_url == clean_url and (
                not allow_network or (now - meta_fetched_at) < MAPPING_TTL_SECONDS
            ):
                raw_local = await self._read_cache_bytes(kind)
                if raw_local:
                    try:
                        parsed = await asyncio.to_thread(parser, raw_local, norm_lang)
                        self._mem[kind] = (clean_url, norm_lang, float(meta_fetched_at or now), parsed)
                        return parsed
                    except Exception:
                        pass
            if not allow_network:
                return {}

            # 2. 网络拉取（支持 gzip 与 If-None-Match 304）
            headers = {
                "Accept-Encoding": "gzip",
                "User-Agent": "MovieClaw-MetaTube-Library/0.1.16",
            }
            if meta_etag and meta_url == clean_url and not force_refresh:
                headers["If-None-Match"] = meta_etag

            client = http_client if http_client is not None else (
                self._http_client if (self._http_client is not None and not proxy) else None
            )
            owned = False
            if client is None:
                kwargs: Dict[str, Any] = {"timeout": max(5.0, float(timeout)), "follow_redirects": True}
                if proxy:
                    kwargs["proxy"] = proxy
                client = httpx.AsyncClient(**kwargs)
                owned = True

            try:
                resp = await client.get(clean_url, headers=headers)
                if resp.status_code == 304:
                    raw_local = await self._read_cache_bytes(kind)
                    if raw_local:
                        parsed = await asyncio.to_thread(parser, raw_local, norm_lang)
                        await self._storage.save_mapping_meta(
                            kind,
                            {
                                "url": clean_url,
                                "etag": resp.headers.get("etag") or meta_etag,
                                "fetched_at": int(now),
                                "entry_count": len(parsed),
                            },
                        )
                        self._mem[kind] = (clean_url, norm_lang, now, parsed)
                        return parsed
                elif resp.status_code == 200 and resp.content:
                    raw_bytes = resp.content
                    parsed = await asyncio.to_thread(parser, raw_bytes, norm_lang)
                    try:
                        await self._write_cache_bytes(kind, raw_bytes)
                    except (PermissionError, OSError, ValueError):
                        pass
                    await self._storage.save_mapping_meta(
                        kind,
                        {
                            "url": clean_url,
                            "etag": resp.headers.get("etag") or "",
                            "fetched_at": int(now),
                            "entry_count": len(parsed),
                        },
                    )
                    self._mem[kind] = (clean_url, norm_lang, now, parsed)
                    return parsed
            except Exception:
                pass
            finally:
                if owned:
                    await client.aclose()

            # 3. 网络不可达时回退过期本地缓存
            if meta_url == clean_url:
                stale_raw = await self._read_cache_bytes(kind)
                if stale_raw:
                    try:
                        parsed = await asyncio.to_thread(parser, stale_raw, norm_lang)
                        self._mem[kind] = (clean_url, norm_lang, now, parsed)
                        return parsed
                    except Exception:
                        pass
            return {}

    async def get_actor_aliases(
        self,
        url: str,
        lang: str = "zh_cn",
        *,
        proxy: str = "",
        timeout: float = 20.0,
        force_refresh: bool = False,
        allow_network: bool = True,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> Dict[str, str]:
        return await self._get_mapping(
            "actor",
            url,
            lang,
            proxy=proxy,
            timeout=timeout,
            force_refresh=force_refresh,
            allow_network=allow_network,
            http_client=http_client,
        )

    async def get_genre_mapping(
        self,
        url: str,
        lang: str = "zh_cn",
        *,
        proxy: str = "",
        timeout: float = 20.0,
        force_refresh: bool = False,
        allow_network: bool = True,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> Dict[str, str]:
        return await self._get_mapping(
            "genre",
            url,
            lang,
            proxy=proxy,
            timeout=timeout,
            force_refresh=force_refresh,
            allow_network=allow_network,
            http_client=http_client,
        )
