"""Gfriends `Filetree.json` 演员头像极速索引与本地 IPC 缓存引擎。

参考 MovieClaw 官方插件 `actor-avatar` 架构：
- 默认使用国内直连 jsDelivr 镜像 `https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/`，
  可切换 GitHub Raw 或任意兼容 Gfriends 目录结构的自定义镜像；
- 拉取 `Filetree.json` 时携带 `Accept-Encoding: gzip` 与 `If-None-Match`（304 复用）；
- 原始索引在内存 gzip 压缩后全部经 MovieClaw 异步 `PLUGIN_FILES` IPC 缓存为
  `plugin/filetree.json.gz`（严守零直接磁盘 I/O，兼容 NAS Docker 降权子进程）；
- 内存归一化索引支持 NFKC、日文重复符展开（々/ゝ/ゞ/ヽ/ヾ）、去空白标点、括号别名拆解，
  优先命中 `AI-Fix-` 高清修复版头像，几百位演员查表仅需毫秒级。
"""

from __future__ import annotations

import asyncio
import gzip
import json
import re
import time
import unicodedata
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote

import httpx

DEFAULT_GFRIENDS_BASE_URL = "https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/"
GFRIENDS_GITHUB_RAW_URL = "https://raw.githubusercontent.com/gfriends/gfriends/master/"
GFRIENDS_TTL_SECONDS = 24 * 3600
GFRIENDS_CACHE_FILENAME = "filetree.json.gz"

_BRACKET_RE = re.compile(r"[（(\[【「『]([^）)\]】」』]+)[）)\]】」』]")
_SPLIT_RE = re.compile(r"[/／、,，・·|]+")
_STRIP_PUNCT_RE = re.compile(r"[\s\-_.'\"`~!@#$%^&*+=:;<>?\\|()（）\[\]【】「」『』・·、,，。/／]+")

_VOICED_MAP = {
    "か": "が", "き": "ぎ", "く": "ぐ", "け": "げ", "こ": "ご",
    "さ": "ざ", "し": "じ", "す": "ず", "せ": "ぜ", "そ": "ぞ",
    "た": "だ", "ち": "ぢ", "つ": "づ", "て": "で", "と": "ど",
    "は": "ば", "ひ": "び", "ふ": "ぶ", "へ": "べ", "ほ": "ぼ",
    "カ": "ガ", "キ": "ギ", "ク": "グ", "ケ": "ゲ", "コ": "ゴ",
    "サ": "ザ", "シ": "ジ", "ス": "ズ", "セ": "ゼ", "ソ": "ゾ",
    "タ": "ダ", "チ": "ヂ", "ツ": "ヅ", "テ": "デ", "ト": "ド",
    "ハ": "バ", "ヒ": "ビ", "フ": "ブ", "ヘ": "ベ", "ホ": "ボ",
}


def normalize_base_url(url: str) -> str:
    clean = (url or "").strip()
    if not clean:
        return ""
    if not clean.endswith("/"):
        clean += "/"
    return clean


def _expand_japanese_iteration_marks(text: str) -> str:
    """展开日文重复符号（々/ゝ/ゞ/ヽ/ヾ），例如 佐々波 -> 佐佐波。"""
    out: List[str] = []
    for ch in text:
        if ch in ("々", "ゝ", "ヽ") and out:
            out.append(out[-1])
        elif ch in ("ゞ", "ヾ") and out:
            out.append(_VOICED_MAP.get(out[-1], out[-1]))
        else:
            out.append(ch)
    return "".join(out)


def normalize_actor_name(name: str) -> str:
    """NFKC 归一化 + 展开日文重复符 + 去空格标点 + 小写。"""
    s = unicodedata.normalize("NFKC", str(name or "")).strip()
    if not s:
        return ""
    s = _expand_japanese_iteration_marks(s)
    s = _STRIP_PUNCT_RE.sub("", s)
    return s.lower()


def extract_actor_name_candidates(name: str) -> List[str]:
    """拆解括号别名与多分隔名，如 `三上悠亜（鬼頭桃菜）` -> ['三上悠亜（鬼頭桃菜）', '三上悠亜', '鬼頭桃菜']。"""
    raw = unicodedata.normalize("NFKC", str(name or "")).strip()
    if not raw:
        return []
    candidates: List[str] = [raw]
    inners = _BRACKET_RE.findall(raw)
    outer = _BRACKET_RE.sub("", raw).strip()
    if outer and outer not in candidates:
        candidates.append(outer)
    for inner in inners:
        for seg in _SPLIT_RE.split(inner):
            s = seg.strip()
            if s and s not in candidates:
                candidates.append(s)
    if outer:
        for seg in _SPLIT_RE.split(outer):
            s = seg.strip()
            if s and s not in candidates:
                candidates.append(s)
    return candidates


def _strip_ext(filename: str) -> str:
    base = filename.split("?", 1)[0]
    if "." in base:
        return base.rsplit(".", 1)[0]
    return base


def _quote_gfriends_file(filename: str) -> str:
    if "?" in filename:
        path_part, query_part = filename.split("?", 1)
        return f"{quote(path_part, safe='') }?{query_part}"
    return quote(filename, safe="")


class GfriendsIndex:
    """内存女优头像映射索引（优先命中 AI-Fix- 高清修复版）。"""

    def __init__(self, base_url: str, mapping: Dict[str, Tuple[bool, str, str]]) -> None:
        self.base_url = normalize_base_url(base_url)
        self._mapping = mapping

    @property
    def size(self) -> int:
        return len(self._mapping)

    @classmethod
    def from_filetree(cls, tree: Dict[str, Any], base_url: str) -> "GfriendsIndex":
        content = tree.get("Content") if isinstance(tree, dict) else None
        if not isinstance(content, dict):
            content = tree if isinstance(tree, dict) else {}

        mapping: Dict[str, Tuple[bool, str, str]] = {}
        for company, entries in content.items():
            if not isinstance(company, str) or not isinstance(entries, dict):
                continue
            for orig_name, rel_file in entries.items():
                if not isinstance(orig_name, str) or not isinstance(rel_file, str):
                    continue
                is_ai_fix = rel_file.startswith("AI-Fix-") or "AI-Fix-" in rel_file
                stem = _strip_ext(orig_name)
                for cand in extract_actor_name_candidates(stem):
                    norm = normalize_actor_name(cand)
                    if not norm:
                        continue
                    prev = mapping.get(norm)
                    if prev is None or (is_ai_fix and not prev[0]):
                        mapping[norm] = (is_ai_fix, company, rel_file)
        return cls(base_url, mapping)

    def lookup(self, names: Iterable[str]) -> Optional[str]:
        if not self.base_url:
            return None
        for raw in names:
            for cand in extract_actor_name_candidates(raw):
                norm = normalize_actor_name(cand)
                if not norm:
                    continue
                hit = self._mapping.get(norm)
                if hit is not None:
                    _, company, rel_file = hit
                    return f"{self.base_url}Content/{quote(company, safe='')}/{_quote_gfriends_file(rel_file)}"
        return None


class GfriendsClient:
    """管理 Gfriends `Filetree.json` 的拉取、ETag 304 复用、PLUGIN_FILES gzip 缓存与内存索引。"""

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
        self._lock = asyncio.Lock()
        self._index: Optional[GfriendsIndex] = None
        self._index_base_url: str = ""
        self._loaded_at: float = 0.0

    def _cache_path(self) -> str:
        return str(self._files.path("plugin", GFRIENDS_CACHE_FILENAME))

    async def _read_cache_tree(self) -> Optional[Dict[str, Any]]:
        path = self._cache_path()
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
        def _decompress_and_parse(data: bytes) -> Optional[Dict[str, Any]]:
            raw_json = gzip.decompress(data)
            parsed = json.loads(raw_json.decode("utf-8"))
            return parsed if isinstance(parsed, dict) else None

        try:
            return await asyncio.to_thread(_decompress_and_parse, raw_gz)
        except Exception:
            return None

    async def _write_cache_bytes(self, raw_json_bytes: bytes) -> None:
        path = self._cache_path()
        tmp_path = f"{path}.tmp"
        gz_bytes = await asyncio.to_thread(gzip.compress, raw_json_bytes, 6)
        fh = await self._files.open(tmp_path, "wb")
        try:
            await asyncio.to_thread(fh.write, gz_bytes)
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass
        await self._files.rename(tmp_path, path)

    async def get_index(
        self,
        base_url: str,
        *,
        proxy: str = "",
        timeout: float = 20.0,
        force_refresh: bool = False,
        allow_network: bool = True,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> Optional[GfriendsIndex]:
        norm_base = normalize_base_url(base_url)
        if not norm_base:
            return None

        now = time.time()
        if (
            not force_refresh
            and self._index is not None
            and self._index_base_url == norm_base
            and (not allow_network or (now - self._loaded_at) < GFRIENDS_TTL_SECONDS)
        ):
            return self._index

        async with self._lock:
            now = time.time()
            if (
                not force_refresh
                and self._index is not None
                and self._index_base_url == norm_base
                and (not allow_network or (now - self._loaded_at) < GFRIENDS_TTL_SECONDS)
            ):
                return self._index

            meta = await self._storage.get_gfriends_meta()
            meta_base = normalize_base_url(str(meta.get("base_url") or ""))
            meta_fetched_at = int(meta.get("fetched_at") or 0)
            meta_etag = str(meta.get("etag") or "")

            # 1. 优先命中本地 PLUGIN_FILES gzip 缓存（非阻塞模式允许先用过期缓存，不阻断启动）
            if not force_refresh and meta_base == norm_base and (
                not allow_network or (now - meta_fetched_at) < GFRIENDS_TTL_SECONDS
            ):
                cached_tree = await self._read_cache_tree()
                if cached_tree is not None:
                    self._index = await asyncio.to_thread(GfriendsIndex.from_filetree, cached_tree, norm_base)
                    self._index_base_url = norm_base
                    self._loaded_at = float(meta_fetched_at or now)
                    return self._index
            if not allow_network:
                return None

            # 2. 网络拉取 Filetree.json（带 gzip 与 If-None-Match）
            headers = {
                "Accept-Encoding": "gzip",
                "User-Agent": "MovieClaw-MetaTube-Library/0.1.16",
            }
            if meta_etag and meta_base == norm_base and not force_refresh:
                headers["If-None-Match"] = meta_etag

            url = f"{norm_base}Filetree.json"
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
                resp = await client.get(url, headers=headers)
                if resp.status_code == 304:
                    cached_tree = await self._read_cache_tree()
                    if cached_tree is not None:
                        self._index = await asyncio.to_thread(GfriendsIndex.from_filetree, cached_tree, norm_base)
                        self._index_base_url = norm_base
                        self._loaded_at = now
                        await self._storage.save_gfriends_meta(
                            {
                                "base_url": norm_base,
                                "etag": resp.headers.get("etag") or meta_etag,
                                "fetched_at": int(now),
                                "entry_count": self._index.size,
                            }
                        )
                        return self._index
                elif resp.status_code == 200:
                    raw_bytes = resp.content

                    def _parse_and_build(data: bytes) -> Optional[GfriendsIndex]:
                        parsed = json.loads(data.decode("utf-8"))
                        if not isinstance(parsed, dict):
                            return None
                        return GfriendsIndex.from_filetree(parsed, norm_base)

                    idx = await asyncio.to_thread(_parse_and_build, raw_bytes)
                    if idx is not None:
                        try:
                            await self._write_cache_bytes(raw_bytes)
                        except (PermissionError, OSError, ValueError):
                            pass
                        await self._storage.save_gfriends_meta(
                            {
                                "base_url": norm_base,
                                "etag": resp.headers.get("etag") or "",
                                "fetched_at": int(now),
                                "entry_count": idx.size,
                            }
                        )
                        self._index = idx
                        self._index_base_url = norm_base
                        self._loaded_at = now
                        return self._index
            except Exception:
                pass
            finally:
                if owned:
                    await client.aclose()

            # 3. 网络不可达时优雅回退至过期本地缓存
            stale_tree = await self._read_cache_tree()
            if stale_tree is not None:
                self._index = await asyncio.to_thread(GfriendsIndex.from_filetree, stale_tree, norm_base)
                self._index_base_url = norm_base
                self._loaded_at = now
                return self._index
            return None
