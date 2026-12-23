"""Kura 藏经阁资料库异步客户端（`POST /api/v1/articles/search` / `GET /api/v1/articles/download/manul`）。

设计要点（DEV_PLAN 第 9 节）：
- 插件运行在 WSL2 / NAS Docker 内，Kura 后端通常在局域网主机（如 `http://<Kura-IP>:8001`），
  故自建 httpx 客户端并固定 `trust_env=False` 直连，避开宿主 `HTTP_PROXY` 误走代理导致 502。
- 鉴权走 Header `X-API-Key`；`save_path` 模板（如 `{section}/{category}`）原样透传，
  由 Kura 后端 `convert_save_path` 展开，插件不展开。
- 搜索结果做轻量归一化：封面取 `img_list` 首图、磁力数取 `len(magnet)`、
  `in_stock`（有 download_log）映射为「已下载」徽标。
"""

from __future__ import annotations

import ipaddress
import json
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, urlencode, urlparse

import httpx

DEFAULT_KURA_BASE_URL = ""
DEFAULT_KURA_DOWNLOADER = "clouddrive"
DEFAULT_KURA_SAVE_PATH = "{section}/{category}"
DEFAULT_KURA_PAGE_SIZE = 48


class KuraError(Exception):
    def __init__(self, message: str, *, status_code: Optional[int] = None, error_kind: str = "request_error") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_kind = error_kind


def redact_secret(text: str, secret: str) -> str:
    if not secret:
        return text
    return text.replace(secret, "***")


def _extract_data(payload: Any) -> Any:
    if isinstance(payload, dict) and "data" in payload:
        return payload["data"]
    return payload


def build_search_payload(
    *,
    website: str = "",
    keyword: str = "",
    section: str = "",
    category: str = "",
    date_range: Any = "",
    page: int = 1,
    page_size: int = DEFAULT_KURA_PAGE_SIZE,
) -> Dict[str, Any]:
    """拼装 Kura `ArticleQuery` 请求体：仅带非空筛选，分页始终携带。

    Kura 后端 `page_size` 上限 100（`le=100`）；`date_range` 为 `{"from", "to"}` 对象。
    """
    payload: Dict[str, Any] = {
        "page": max(1, int(page or 1)),
        "page_size": max(1, min(int(page_size or DEFAULT_KURA_PAGE_SIZE), 100)),
    }
    for key, value in (("website", website), ("keyword", keyword), ("section", section), ("category", category)):
        text = str(value or "").strip()
        if text:
            payload[key] = text
    if isinstance(date_range, dict) and date_range:
        payload["date_range"] = date_range
    elif isinstance(date_range, str) and date_range.strip():
        payload["date_range"] = date_range.strip()
    return payload


def build_push_url(article_id: Any) -> str:
    """拼装推送下载相对 URL，走 Kura 后端 `/api/v1/articles/download` 默认下载规则。"""
    params = {"article_id": str(article_id)}
    return "/api/v1/articles/download?" + urlencode(params)


IMG_PROXY_PREFIX = "/api/v1/img-proxy/"


def _is_forbidden_ip_literal(hostname: str) -> bool:
    host = (hostname or "").strip().strip("[]")
    if not host:
        return True
    if host.lower() in ("localhost", "ip6-localhost"):
        return True
    try:
        ip_obj = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        ip_obj = ip_obj.ipv4_mapped
    return (
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def _validate_public_http_url(raw: str) -> bool:
    parsed = urlparse(raw)
    if (parsed.scheme or "").lower() not in ("http", "https"):
        return False
    if not parsed.hostname or _is_forbidden_ip_literal(parsed.hostname):
        return False
    return True


def normalize_cover_path(raw_url: str) -> str:
    """将 Kura 封面 URL 规范化为相对代理路径 `/api/v1/img-proxy/...`，拒绝非预期协议与内网地址。"""
    text = str(raw_url or "").strip()
    if not text:
        return ""
    if text.startswith(IMG_PROXY_PREFIX):
        if ".." in text.split("?", 1)[0]:
            return ""
        parsed = urlparse(text)
        if parsed.scheme or parsed.netloc:
            return ""
        qs = parse_qs(parsed.query)
        inner_urls = qs.get("url")
        if inner_urls:
            inner = inner_urls[0].strip()
            if not _validate_public_http_url(inner):
                return ""
        return text
    if text.startswith("//"):
        text = f"https:{text}"
    if text.startswith(("http://", "https://")):
        if not _validate_public_http_url(text):
            return ""
        return f"/api/v1/img-proxy/?url={quote(text, safe='')}"
    return ""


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


def _first_cover(img_list: Any) -> str:
    if not isinstance(img_list, list):
        return ""
    for item in img_list:
        if isinstance(item, str) and len(item.strip()) >= 4:
            return item.strip()
        if isinstance(item, dict):
            for key in ("url", "src", "image", "cover"):
                val = item.get(key)
                if isinstance(val, str) and len(val.strip()) >= 4:
                    return val.strip()
    return ""


def _as_str_list(value: Any) -> List[str]:
    """兼容 PostgreSQL ARRAY（list）与 SQLite JSON 字符串两种形态。

    SQLite 模式下 ARRAY 偶尔被解为逐字符 list（如 ['[', '"', ...]），
    此时拼接后按 JSON 重新解析。
    """
    if isinstance(value, list) and value and all(isinstance(v, str) and len(v) == 1 for v in value):
        joined = "".join(value)
        if joined.lstrip().startswith("["):
            return _as_str_list(joined)
    if isinstance(value, list):
        return [str(v).strip() for v in value if str(v).strip()]
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        if isinstance(parsed, list):
            return [str(v).strip() for v in parsed if str(v).strip()]
    return []


def normalize_kura_article(raw: Dict[str, Any], *, pushed: bool = False) -> Dict[str, Any]:
    """将 Kura Article 全字段归一化为前端卡片所需结构。"""
    magnet = _as_str_list(raw.get("magnet"))
    img_list = raw.get("img_list") or raw.get("preview_images") or []
    size = raw.get("size")
    size_mib: Optional[float] = None
    if isinstance(size, (int, float)) and not isinstance(size, bool):
        size_mib = float(size)
    elif isinstance(size, str) and size.strip():
        try:
            size_mib = float(size.strip())
        except ValueError:
            size_mib = None
    publish_date = str(raw.get("publish_date") or raw.get("date") or raw.get("created_at") or "").strip()
    return {
        "id": raw.get("id"),
        "article_id": raw.get("id"),
        "title": str(raw.get("title") or "").strip(),
        "match_number": str(raw.get("match_number") or raw.get("number") or raw.get("code") or "").strip(),
        "website": str(raw.get("website") or "").strip(),
        "section": str(raw.get("section") or "").strip(),
        "category": str(raw.get("category") or "").strip(),
        "size": size,
        "size_mib": size_mib,
        "magnet_count": len(magnet),
        "publish_date": publish_date[:10] if publish_date else "",
        "in_stock": bool(raw.get("in_stock")),
        "in_library": bool(raw.get("in_library")),
        "cover_url": _first_cover(img_list if isinstance(img_list, list) else _as_str_list(img_list)),
        "pushed": bool(pushed),
    }


class KuraClient:
    """Kura 藏经阁 API 异步客户端（直连，不走环境代理）。"""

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

    def _headers(self) -> Dict[str, str]:
        headers = {
            "Accept": "application/json",
            "User-Agent": "MovieClaw-MetaTube-Library/0.2.3",
        }
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        return headers

    def _get_client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._owned_client is None:
            # trust_env=False：禁用 HTTP_PROXY/HTTPS_PROXY 环境变量，避免局域网直连被代理劫持成 502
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

    async def _request(self, method: str, path: str, *, json_body: Optional[Dict[str, Any]] = None) -> Any:
        if not self.base_url:
            raise KuraError("尚未配置 Kura 地址", error_kind="not_configured")
        url = f"{self.base_url}{path}"
        last_exc: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = await self._get_client().request(
                    method, url, headers=self._headers(), json=json_body, timeout=self.timeout
                )
            except httpx.TimeoutException as exc:
                last_exc = KuraError(f"Kura 请求超时 ({self.timeout:.0f}s)", error_kind="timeout")
                if attempt < self.max_retries:
                    continue
                raise last_exc from exc
            except httpx.HTTPError as exc:
                last_exc = KuraError(f"Kura 网络异常: {redact_secret(str(exc), self.api_key)}", error_kind="network")
                if attempt < self.max_retries:
                    continue
                raise last_exc from exc
            if resp.status_code in (401, 403):
                raise KuraError(
                    f"Kura 鉴权失败 (HTTP {resp.status_code})，请检查 API Key",
                    status_code=resp.status_code, error_kind="auth",
                )
            if resp.status_code >= 500:
                last_exc = KuraError(f"Kura 上游返回 HTTP {resp.status_code}", status_code=resp.status_code, error_kind="upstream_5xx")
                if attempt < self.max_retries:
                    continue
                raise last_exc
            if resp.status_code >= 400:
                raise KuraError(f"Kura 请求失败 (HTTP {resp.status_code})", status_code=resp.status_code, error_kind="http_error")
            try:
                return resp.json()
            except ValueError as exc:
                raise KuraError("Kura 返回了非 JSON 响应", error_kind="invalid_json") from exc
        if last_exc is not None:
            raise last_exc
        raise KuraError("Kura 请求失败", error_kind="unknown")

    async def search_articles(
        self,
        *,
        website: str = "",
        keyword: str = "",
        section: str = "",
        category: str = "",
        date_range: str = "",
        page: int = 1,
        page_size: int = DEFAULT_KURA_PAGE_SIZE,
        pushed_ids: Optional[Any] = None,
    ) -> Dict[str, Any]:
        payload = build_search_payload(
            website=website, keyword=keyword, section=section, category=category,
            date_range=date_range, page=page, page_size=page_size,
        )
        data = _extract_data(await self._request("POST", "/api/v1/articles/search", json_body=payload))
        pushed = {str(p) for p in (pushed_ids or ())}
        if isinstance(data, dict):
            raw_items = data.get("items") or data.get("results") or []
            total = data.get("total")
            if total is None:
                total = data.get("count")
            if total is None:
                total = len(raw_items) if isinstance(raw_items, list) else 0
        elif isinstance(data, list):
            raw_items, total = data, len(data)
        else:
            raw_items, total = [], 0
        items = [
            normalize_kura_article(item, pushed=str(item.get("id")) in pushed)
            for item in (raw_items if isinstance(raw_items, list) else [])
            if isinstance(item, dict)
        ]
        return {
            "items": items,
            "total": int(total or 0),
            "page": payload["page"],
            "page_size": payload["page_size"],
        }

    async def push_download(self, article_id: Any) -> Dict[str, Any]:
        """推送下载（GET /api/v1/articles/download）：走 Kura 后端下载规则，成功即视为已下发。

        注意：后端失败时仍返回 HTTP 200 且 `{"code": 1, "message": ...}`，须按 code 判定。
        """
        if article_id is None or str(article_id).strip() == "":
            raise KuraError("缺少 article_id", error_kind="invalid")
        resp = await self._request("GET", build_push_url(article_id))
        if isinstance(resp, dict) and "code" in resp and int(resp.get("code") or 0) != 0:
            raise KuraError(str(resp.get("message") or "Kura 推送下载失败"), error_kind="push_failed")
        data = _extract_data(resp)
        return {
            "ok": True,
            "article_id": article_id,
            "message": str(resp.get("message") or "") if isinstance(resp, dict) else "",
            "response": data if isinstance(data, dict) else {},
        }

    async def categories(self) -> Dict[str, Any]:
        """拉取网站 / 分区 / 分类筛选项（`GET /api/v1/articles/categories`）。"""
        data = _extract_data(await self._request("GET", "/api/v1/articles/categories"))
        if isinstance(data, dict):
            def _as_list(key: str) -> List[str]:
                val = data.get(key)
                return [str(v).strip() for v in val if str(v).strip()] if isinstance(val, list) else []

            out = {
                "websites": _as_list("websites") or _as_list("website"),
                "sections": _as_list("sections") or _as_list("section"),
                "categories": _as_list("categories") or _as_list("category"),
            }
            if not any(out.values()):
                # 兜底：后端可能直接返回 {website: [...], section: [...], category: [...]}
                out = {
                    "websites": _as_list("website"), "sections": _as_list("section"),
                    "categories": _as_list("category"),
                }
            return out
        if isinstance(data, list):
            # 后端返回网站树：[{name, count, sections: [{name, categories: [{name}]}]}]
            websites: List[str] = []
            sections: List[str] = []
            cats: List[str] = []
            for node in data:
                if isinstance(node, dict) and str(node.get("name") or "").strip():
                    websites.append(str(node["name"]).strip())
                    for sec in node.get("sections") or []:
                        if isinstance(sec, dict) and str(sec.get("name") or "").strip():
                            sections.append(str(sec["name"]).strip())
                            for cat in sec.get("categories") or []:
                                if isinstance(cat, dict) and str(cat.get("name") or "").strip():
                                    cats.append(str(cat["name"]).strip())
                                elif isinstance(cat, str) and cat.strip():
                                    cats.append(cat.strip())
                elif isinstance(node, str) and node.strip():
                    cats.append(node.strip())
            return {"websites": websites, "sections": sections, "categories": cats}
        return {"websites": [], "sections": [], "categories": []}

    async def test_connection(self) -> Dict[str, Any]:
        if not self.base_url:
            return {"ok": False, "latency_ms": 0, "message": "请先填写 Kura 地址"}
        t0 = time.monotonic()
        try:
            cats = await self.categories()
            latency_ms = int((time.monotonic() - t0) * 1000)
            total = sum(len(v) for v in cats.values())
            return {
                "ok": True, "latency_ms": latency_ms,
                "categories": total,
                "message": f"Kura 连接成功（{latency_ms}ms，分类接口返回 {total} 个筛选项）",
            }
        except KuraError as exc:
            return {
                "ok": False, "latency_ms": int((time.monotonic() - t0) * 1000),
                "error_kind": exc.error_kind, "message": str(exc),
            }

    async def fetch_image(self, src: str) -> Tuple[bytes, str]:
        """代理拉取 Kura 封面图片（仅允许请求已配置 `kura_base_url` 上的 `/api/v1/img-proxy/...`）。"""
        if not self.base_url:
            raise KuraError("尚未配置 Kura 地址", status_code=400, error_kind="not_configured")
        path = normalize_cover_path(src)
        if not path or not path.startswith(IMG_PROXY_PREFIX):
            raise KuraError("非法的图片地址", status_code=400, error_kind="invalid_image_url")
        url = f"{self.base_url}{path}"
        base_parsed = urlparse(self.base_url)
        target_parsed = urlparse(url)
        if target_parsed.scheme != base_parsed.scheme or target_parsed.netloc != base_parsed.netloc:
            raise KuraError("禁止跨域转发图片请求", status_code=400, error_kind="invalid_image_url")
        headers = {
            "Accept": "image/*,*/*;q=0.8",
            "User-Agent": "MovieClaw-MetaTube-Library/0.2.3",
        }
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        try:
            resp = await self._get_client().get(url, headers=headers, timeout=self.timeout)
        except httpx.TimeoutException as exc:
            raise KuraError(f"Kura 图片请求超时 ({self.timeout:.0f}s)", status_code=504, error_kind="timeout") from exc
        except httpx.HTTPError as exc:
            raise KuraError(f"Kura 图片网络异常: {redact_secret(str(exc), self.api_key)}", status_code=502, error_kind="network") from exc
        if resp.status_code in (401, 403):
            raise KuraError(f"Kura 图片鉴权失败 (HTTP {resp.status_code})", status_code=resp.status_code, error_kind="auth")
        if resp.status_code == 404:
            raise KuraError("Kura 图片不存在", status_code=404, error_kind="not_found")
        if resp.status_code >= 400:
            raise KuraError(f"Kura 图片请求失败 (HTTP {resp.status_code})", status_code=resp.status_code, error_kind="http_error")
        content = resp.content or b""
        content_type = (resp.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        if content_type.startswith("image/"):
            return content, content_type
        sniffed = _sniff_image_media_type(content)
        if sniffed:
            return content, sniffed
        raise KuraError("Kura 返回了非图片响应", status_code=502, error_kind="invalid_image")
