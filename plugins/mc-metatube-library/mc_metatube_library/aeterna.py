"""Aeterna 异步客户端（刮削 `GET /api/v1/scrape/{番号}` + 资源搜索 `GET /api/v1/articles/torrents`）。

设计要点：
- 插件运行在 NAS Docker 内，Aeterna 后端通常在局域网主机（如 `http://192.168.31.2:7788`），
  故自建 httpx 客户端并固定 `trust_env=False` 直连，避开宿主 `HTTP_PROXY` 误走代理导致 502。
- 鉴权走 Header `X-API-Key`。
- 刮削分两档：`online=false` 只查 Aeterna 本地库、可并发；默认联网补全是服务端单槽位，
  忙时返回 503 + `Retry-After`，调用方须串行化并按提示重试（见 pipeline 的在线锁）。
- 资源搜索接口无分页参数、一次全量返回，分页/筛选/排序在插件内完成；
  精确番号（带横杠）可能搜不到，`search_torrents` 内置变体与前缀回退策略。
- 图片 URL 走 Aeterna 图片代理，下载不带 Key；`fetch_image` 仅允许已配置
  `aeterna_base_url` 同源地址，内网地址因是用户显式配置而放行，其余一律拒绝防 SSRF。
"""

from __future__ import annotations

import re
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse

import httpx

DEFAULT_AETERNA_BASE_URL = "http://192.168.31.2:7788"
DEFAULT_AETERNA_PAGE_SIZE = 48
USER_AGENT = "MovieClaw-MetaTube-Library/0.3.0"


class AeternaError(Exception):
    def __init__(
        self,
        message: str,
        *,
        status_code: Optional[int] = None,
        error_kind: str = "request_error",
        retry_after: Optional[float] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_kind = error_kind
        self.retry_after = retry_after


def redact_secret(text: str, secret: str) -> str:
    if not secret:
        return text
    return text.replace(secret, "***")


def _extract_data(payload: Any) -> Any:
    if isinstance(payload, dict) and "data" in payload:
        return payload["data"]
    return payload


def _sniff_image_media_type(data: bytes) -> str:
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return ""


def _image_url(value: Any) -> str:
    """Aeterna images 字段形态：{poster: {url, original, source}, stills: [{url, ...}]}。"""
    if isinstance(value, dict):
        for key in ("url", "original", "src"):
            val = value.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    if isinstance(value, str):
        return value.strip()
    return ""


def normalize_aeterna_movie(raw: Dict[str, Any], fallback_code: str = "") -> Dict[str, Any]:
    """将 Aeterna 刮削详情转换为插件标准作品结构（与 normalize_metatube_movie 同构）。"""
    number = str(raw.get("number") or fallback_code or "").strip().upper()
    cn_title = str(raw.get("cn_title") or "").strip()
    title = cn_title or str(raw.get("title") or number).strip()
    orig_title = str(raw.get("title") or title).strip()
    plot = str(raw.get("cn_description") or raw.get("description") or "").strip()

    release_raw = str(raw.get("release_date") or "").strip()
    release_date = ""
    year: Optional[int] = None
    m_date = re.search(r"(\d{4})-(\d{2})-(\d{2})", release_raw)
    if m_date:
        release_date = f"{m_date.group(1)}-{m_date.group(2)}-{m_date.group(3)}"
        year = int(m_date.group(1))
    if year is None and raw.get("year"):
        try:
            year = int(raw["year"])
        except (TypeError, ValueError):
            year = None

    runtime_min: Optional[int] = None
    if raw.get("duration"):
        try:
            dv = int(raw["duration"])
            if dv > 0:
                runtime_min = dv
        except (TypeError, ValueError):
            pass

    rating: Optional[float] = None
    score = raw.get("score")
    if score is not None:
        try:
            sv = float(score)
            if 0 < sv <= 5:
                rating = round(sv * 2.0, 1)
            elif 5 < sv <= 10:
                rating = round(sv, 1)
        except (TypeError, ValueError):
            pass

    actors: List[Dict[str, Any]] = []
    seen_a: set = set()
    for a in raw.get("actors") or []:
        if isinstance(a, dict):
            name = str(a.get("cn_name") or a.get("name") or "").strip()
            thumb = str(a.get("avatar") or "").strip() or None
        else:
            name = str(a or "").strip()
            thumb = None
        if name and name not in seen_a:
            seen_a.add(name)
            actors.append({"name": name, "role": None, "thumb": thumb})

    genres = [str(g).strip() for g in (raw.get("genres") or []) if str(g).strip()]

    images = raw.get("images") if isinstance(raw.get("images"), dict) else {}
    poster_url = _image_url(images.get("poster"))
    fanart_url = _image_url(images.get("fanart"))
    thumb_url = _image_url(images.get("thumb")) or poster_url
    cover_url = fanart_url or poster_url
    stills: List[str] = []
    for item in images.get("stills") or []:
        u = _image_url(item)
        if u:
            stills.append(u)

    producer = str(raw.get("producer") or "").strip()
    publisher = str(raw.get("publisher") or "").strip()

    return {
        "code": number,
        "provider": "aeterna",
        "provider_id": number,
        "homepage": str(raw.get("detail_url") or "").strip(),
        "title": title,
        "orig_title": orig_title,
        "sort_title": number or title,
        "plot": plot,
        "release_date": release_date or None,
        "year": year,
        "runtime_min": runtime_min,
        "rating": rating,
        "studio": producer or publisher,
        "maker": producer or publisher,
        "label": publisher,
        "director": str(raw.get("director") or "").strip(),
        "series": str(raw.get("series") or "").strip(),
        "genres": genres,
        "actors": actors,
        "cover_url": cover_url,
        "thumb_url": thumb_url,
        "poster_url": poster_url,
        "fanart_url": fanart_url,
        "preview_images": stills[:6],
    }


# 刮削完整度判定：这些关键字段缺失时视为「字段不全」，触发联网补全 / MetaTube 兜底合并
KEY_SCRAPE_FIELDS = ("title", "plot", "actors", "genres", "cover_url", "release_date")


def missing_key_fields(work: Dict[str, Any]) -> List[str]:
    missing: List[str] = []
    for field in KEY_SCRAPE_FIELDS:
        val = work.get(field)
        if val is None or val == "" or val == []:
            missing.append(field)
    # title 退化为番号本身时视为缺失
    if work.get("title") and work.get("code") and str(work["title"]).upper() == str(work["code"]).upper():
        if "title" not in missing:
            missing.append("title")
    return missing


def merge_work_fields(primary: Dict[str, Any], fallback: Dict[str, Any]) -> Dict[str, Any]:
    """字段合并兜底：Aeterna 为主，仅用 MetaTube 补 Aeterna 缺失/为空的字段。

    provider/provider_id 保持 Aeterna（图片走 Aeterna 代理 URL）；
    演员按名去重合并，Aeterna 演员优先、MetaTube 独有演员追加。
    """
    out = dict(primary)
    for key, val in (fallback or {}).items():
        if key in ("provider", "provider_id", "code"):
            continue
        cur = out.get(key)
        if cur is None or cur == "" or cur == []:
            if val is not None and val != "" and val != []:
                out[key] = val
    # title 退化为番号时用兜底标题
    if out.get("code") and str(out.get("title") or "").upper() == str(out["code"]).upper():
        fb_title = str((fallback or {}).get("title") or "").strip()
        if fb_title and fb_title.upper() != str(out["code"]).upper():
            out["title"] = fb_title
    # 演员合并（Aeterna 优先，补 MetaTube 独有）
    merged_actors: List[Dict[str, Any]] = []
    seen: set = set()
    for src in (primary.get("actors") or [], (fallback or {}).get("actors") or []):
        for a in src:
            if not isinstance(a, dict):
                continue
            name = str(a.get("name") or "").strip()
            if name and name not in seen:
                seen.add(name)
                merged_actors.append(a)
    if merged_actors:
        out["actors"] = merged_actors
    return out


_CODE_RE = re.compile(r"^([A-Za-z]{2,10})[-_ ]?(\d{2,6})$")


def extract_code_from_title(title: str) -> str:
    """从资源标题粗提取番号（用于封面懒加载与精确过滤），提取不到返回空串。"""
    text = str(title or "")
    m = re.search(r"\b([A-Za-z]{2,10})[-_](\d{2,6})\b", text)
    if m:
        return f"{m.group(1).upper()}-{m.group(2)}"
    m = re.search(r"\b([A-Za-z]{3,10})(\d{3,6})\b", text)
    if m:
        return f"{m.group(1).upper()}-{m.group(2)}"
    return ""


def normalize_torrent_item(raw: Dict[str, Any]) -> Dict[str, Any]:
    """将 Aeterna torrents 条目归一化为前端卡片结构。"""
    title = str(raw.get("title") or "").strip()
    size_mb = raw.get("size_mb")
    try:
        size_mb_val: Optional[float] = float(size_mb) if size_mb is not None else None
    except (TypeError, ValueError):
        size_mb_val = None
    try:
        seeders = int(raw.get("seeders") or 0)
    except (TypeError, ValueError):
        seeders = 0
    return {
        "id": raw.get("id"),
        "title": title,
        "code": extract_code_from_title(title),
        "site": str(raw.get("site") or "").strip(),
        "size_mb": size_mb_val,
        "seeders": seeders,
        "chinese": bool(raw.get("chinese")),
        "uc": bool(raw.get("uc")),
        "uhd": bool(raw.get("uhd")),
        "free": bool(raw.get("free")),
        "magnet": str(raw.get("download_url") or "").strip(),
    }


def filter_sort_torrents(
    items: List[Dict[str, Any]],
    *,
    site: str = "",
    only_chinese: bool = False,
    only_uc: bool = False,
    only_uhd: bool = False,
    only_free: bool = False,
    sort: str = "seeders",
) -> List[Dict[str, Any]]:
    out = list(items)
    if site:
        out = [it for it in out if it.get("site") == site]
    if only_chinese:
        out = [it for it in out if it.get("chinese")]
    if only_uc:
        out = [it for it in out if it.get("uc")]
    if only_uhd:
        out = [it for it in out if it.get("uhd")]
    if only_free:
        out = [it for it in out if it.get("free")]
    if sort == "size_desc":
        out.sort(key=lambda it: -(it.get("size_mb") or 0))
    elif sort == "size_asc":
        out.sort(key=lambda it: (it.get("size_mb") is None, it.get("size_mb") or 0))
    else:  # seeders（默认）
        out.sort(key=lambda it: -(it.get("seeders") or 0))
    return out


class AeternaClient:
    """Aeterna API 异步客户端（直连，不走环境代理）。"""

    def __init__(
        self,
        base_url: str,
        *,
        api_key: str = "",
        timeout: float = 15.0,
        max_retries: int = 1,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.base_url = (base_url or "").strip().rstrip("/")
        self.api_key = (api_key or "").strip()
        self.timeout = max(3.0, min(float(timeout or 15.0), 120.0))
        self.max_retries = max(0, min(int(max_retries if max_retries is not None else 1), 5))
        self._external_client = http_client
        self._owned_client: Optional[httpx.AsyncClient] = None

    @property
    def configured(self) -> bool:
        return bool(self.base_url and self.api_key)

    def _headers(self) -> Dict[str, str]:
        headers = {
            "Accept": "application/json",
            "User-Agent": USER_AGENT,
        }
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        return headers

    def _get_client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._owned_client is None:
            # trust_env=False：禁用 HTTP_PROXY/HTTPS_PROXY，避免局域网直连被代理劫持成 502
            self._owned_client = httpx.AsyncClient(
                timeout=self.timeout,
                follow_redirects=True,
                trust_env=False,
            )
        return self._owned_client

    async def aclose(self) -> None:
        if self._owned_client is not None:
            await self._owned_client.aclose()
            self._owned_client = None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        allow_404: bool = False,
    ) -> Any:
        if not self.base_url:
            raise AeternaError("尚未配置 Aeterna 地址", error_kind="not_configured")
        url = f"{self.base_url}{path}"
        last_exc: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = await self._get_client().request(
                    method, url, headers=self._headers(), params=params, timeout=self.timeout
                )
            except httpx.TimeoutException as exc:
                last_exc = AeternaError(f"Aeterna 请求超时 ({self.timeout:.0f}s)", error_kind="timeout")
                if attempt < self.max_retries:
                    continue
                raise last_exc from exc
            except httpx.HTTPError as exc:
                last_exc = AeternaError(
                    f"Aeterna 网络异常: {redact_secret(str(exc), self.api_key)}", error_kind="network"
                )
                if attempt < self.max_retries:
                    continue
                raise last_exc from exc
            if resp.status_code in (401, 403):
                raise AeternaError(
                    f"Aeterna 鉴权失败 (HTTP {resp.status_code})，请检查 API Key",
                    status_code=resp.status_code, error_kind="auth",
                )
            if resp.status_code == 404 and allow_404:
                return None
            if resp.status_code == 503:
                retry_after: Optional[float] = None
                raw_ra = resp.headers.get("retry-after") or resp.headers.get("Retry-After")
                if raw_ra:
                    try:
                        retry_after = max(0.0, min(float(raw_ra), 60.0))
                    except (TypeError, ValueError):
                        retry_after = None
                raise AeternaError(
                    "Aeterna 联网刮削忙（单槽位），请稍后重试",
                    status_code=503, error_kind="busy", retry_after=retry_after,
                )
            if resp.status_code >= 500:
                last_exc = AeternaError(
                    f"Aeterna 上游返回 HTTP {resp.status_code}",
                    status_code=resp.status_code, error_kind="upstream_5xx",
                )
                if attempt < self.max_retries:
                    continue
                raise last_exc
            if resp.status_code >= 400:
                raise AeternaError(
                    f"Aeterna 请求失败 (HTTP {resp.status_code})",
                    status_code=resp.status_code, error_kind="http_error",
                )
            try:
                return resp.json()
            except ValueError as exc:
                raise AeternaError("Aeterna 返回了非 JSON 响应", error_kind="invalid_json") from exc
        if last_exc is not None:
            raise last_exc
        raise AeternaError("Aeterna 请求失败", error_kind="unknown")

    async def scrape(self, code: str, *, online: bool = False) -> Optional[Dict[str, Any]]:
        """按番号刮削；未命中返回 None。online=True 走联网补全（服务端单槽位，忙时抛 busy）。"""
        norm = str(code or "").strip().upper()
        if not norm:
            return None
        payload = await self._request(
            "GET",
            f"/api/v1/scrape/{quote(norm, safe='')}",
            params=None if online else {"online": "false"},
            allow_404=True,
        )
        if payload is None:
            return None
        data = _extract_data(payload)
        if not isinstance(data, dict) or not data:
            return None
        if isinstance(payload, dict) and int(payload.get("code") or 0) != 0:
            return None
        return data

    async def _torrents_once(self, keyword: str) -> List[Dict[str, Any]]:
        payload = await self._request(
            "GET", "/api/v1/articles/torrents", params={"keyword": keyword}
        )
        data = _extract_data(payload)
        if isinstance(data, dict):
            raw_items = data.get("items") or data.get("results") or []
        elif isinstance(data, list):
            raw_items = data
        else:
            raw_items = []
        return [
            normalize_torrent_item(item)
            for item in (raw_items if isinstance(raw_items, list) else [])
            if isinstance(item, dict)
        ]

    async def search_torrents(self, keyword: str) -> List[Dict[str, Any]]:
        """资源搜索（全量返回，分页/筛选由调用方在插件内完成）。

        番号变体策略：关键词形如番号时，先按原样搜；0 结果则依次尝试
        去横杠变体、字母前缀搜索后按标题含番号（横杠/无横杠两种形态）过滤。
        非番号关键词只搜一次。
        """
        kw = str(keyword or "").strip()
        if not kw:
            return []
        items = await self._torrents_once(kw)
        if items:
            return items
        m = _CODE_RE.match(kw.replace(" ", ""))
        if not m:
            return items
        prefix, digits = m.group(1).upper(), m.group(2)
        variants = [f"{prefix}{digits}", f"{prefix}-{digits}"]
        for variant in variants:
            if variant.upper() == kw.upper():
                continue
            items = await self._torrents_once(variant)
            if items:
                return items
        # 前缀回退：搜字母前缀，再按标题过滤出目标番号
        items = await self._torrents_once(prefix)
        if not items:
            return items
        needles = (f"{prefix}-{digits}", f"{prefix}{digits}", f"{prefix}_{digits}")
        filtered = [
            it for it in items
            if any(n in str(it.get("title") or "").upper().replace(" ", "") for n in needles)
            or str(it.get("code") or "").upper() == f"{prefix}-{digits}"
        ]
        return filtered

    async def test_connection(self) -> Dict[str, Any]:
        if not self.base_url:
            return {"ok": False, "latency_ms": 0, "message": "请先填写 Aeterna 地址"}
        if not self.api_key:
            return {"ok": False, "latency_ms": 0, "message": "请先填写 Aeterna API Key"}
        t0 = time.monotonic()
        try:
            # 用一个不存在的番号探活：鉴权通过时返回 404 未找到，Key 无效返回 401
            await self.scrape("TEST-000", online=False)
            latency_ms = int((time.monotonic() - t0) * 1000)
            return {
                "ok": True,
                "latency_ms": latency_ms,
                "message": f"Aeterna 连接成功（{latency_ms}ms，API Key 鉴权通过）",
            }
        except AeternaError as exc:
            return {
                "ok": False,
                "latency_ms": int((time.monotonic() - t0) * 1000),
                "error_kind": exc.error_kind,
                "message": str(exc),
            }

    async def fetch_image(self, src: str) -> Tuple[bytes, str]:
        """下载 Aeterna 图片代理 URL（仅允许已配置 aeterna_base_url 同源，防 SSRF）。"""
        if not self.base_url:
            raise AeternaError("尚未配置 Aeterna 地址", status_code=400, error_kind="not_configured")
        text = str(src or "").strip()
        if text.startswith("/"):
            text = f"{self.base_url}{text}"
        parsed = urlparse(text)
        base_parsed = urlparse(self.base_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise AeternaError("非法的图片地址", status_code=400, error_kind="invalid_image_url")
        # 用户显式配置的 Aeterna 主机（含内网 IP）放行；其余主机一律拒绝
        if parsed.netloc.lower() != base_parsed.netloc.lower():
            raise AeternaError("禁止跨域转发图片请求", status_code=400, error_kind="invalid_image_url")
        headers = {
            "Accept": "image/*,*/*;q=0.8",
            "User-Agent": USER_AGENT,
        }
        try:
            resp = await self._get_client().get(text, headers=headers, timeout=self.timeout)
        except httpx.TimeoutException as exc:
            raise AeternaError(
                f"Aeterna 图片请求超时 ({self.timeout:.0f}s)", status_code=504, error_kind="timeout"
            ) from exc
        except httpx.HTTPError as exc:
            raise AeternaError(
                f"Aeterna 图片网络异常: {redact_secret(str(exc), self.api_key)}",
                status_code=502, error_kind="network",
            ) from exc
        if resp.status_code in (401, 403):
            raise AeternaError(
                f"Aeterna 图片鉴权失败 (HTTP {resp.status_code})",
                status_code=resp.status_code, error_kind="auth",
            )
        if resp.status_code == 404:
            raise AeternaError("Aeterna 图片不存在", status_code=404, error_kind="not_found")
        if resp.status_code >= 400:
            raise AeternaError(
                f"Aeterna 图片请求失败 (HTTP {resp.status_code})",
                status_code=resp.status_code, error_kind="http_error",
            )
        content = resp.content or b""
        content_type = (resp.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        if content_type.startswith("image/"):
            return content, content_type
        sniffed = _sniff_image_media_type(content)
        if sniffed:
            return content, sniffed
        raise AeternaError("Aeterna 返回了非图片响应", status_code=502, error_kind="invalid_image")
