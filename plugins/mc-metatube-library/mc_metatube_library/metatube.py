"""MetaTube Server 异步客户端（支持 Token、并发限流 Semaphore、退避重试与图片代理参数）。"""

from __future__ import annotations

import asyncio
import random
import re
import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote, urlencode

import httpx


class MetaTubeError(Exception):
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


class MetaTubeClient:
    """兼容 metatube-sdk-go / metatube-server HTTP API 的异步客户端。"""

    def __init__(
        self,
        base_url: str,
        *,
        token: str = "",
        timeout: float = 15.0,
        concurrency: int = 3,
        jitter_ms: int = 120,
        max_retries: int = 2,
        proxy: str = "",
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.base_url = (base_url or "").strip().rstrip("/")
        self.token = (token or "").strip()
        self.timeout = max(3.0, min(float(timeout or 15.0), 120.0))
        self.concurrency = max(1, min(int(concurrency or 3), 8))
        self.jitter_ms = max(0, min(int(jitter_ms or 0), 3000))
        self.max_retries = max(0, min(int(max_retries if max_retries is not None else 2), 5))
        self.proxy = (proxy or "").strip()
        self._sem = asyncio.Semaphore(self.concurrency)
        self._external_client = http_client
        self._owned_client: Optional[httpx.AsyncClient] = None

    def _headers(self) -> Dict[str, str]:
        headers = {
            "Accept": "application/json",
            "User-Agent": "MovieClaw-MetaTube-Library/0.1.13",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def _get_client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        if self._owned_client is None:
            kwargs: Dict[str, Any] = {
                "timeout": self.timeout,
                "follow_redirects": True,
            }
            if self.proxy:
                kwargs["proxy"] = self.proxy
            self._owned_client = httpx.AsyncClient(**kwargs)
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
        expect_json: bool = True,
        max_bytes: int = 12 * 1024 * 1024,
    ) -> Any:
        if not self.base_url:
            raise MetaTubeError("尚未配置 MetaTube Server 地址", error_kind="not_configured")

        url = f"{self.base_url}{path}"
        last_exc: Optional[Exception] = None

        for attempt in range(self.max_retries + 1):
            async with self._sem:
                if self.jitter_ms > 0 and attempt == 0:
                    await asyncio.sleep(random.uniform(0.0, self.jitter_ms / 1000.0))
                try:
                    client = self._get_client()
                    resp = await client.request(
                        method,
                        url,
                        params=params,
                        headers=self._headers(),
                        timeout=self.timeout,
                    )
                except httpx.TimeoutException as exc:
                    last_exc = MetaTubeError(
                        f"MetaTube 请求超时 ({self.timeout:.0f}s)", error_kind="timeout"
                    )
                    if attempt < self.max_retries:
                        await asyncio.sleep(0.5 * (2**attempt))
                        continue
                    raise last_exc from exc
                except httpx.HTTPError as exc:
                    msg = redact_secret(str(exc), self.token)
                    last_exc = MetaTubeError(f"MetaTube 网络异常: {msg}", error_kind="network")
                    if attempt < self.max_retries:
                        await asyncio.sleep(0.5 * (2**attempt))
                        continue
                    raise last_exc from exc

            if resp.status_code in (401, 403):
                raise MetaTubeError(
                    f"MetaTube 鉴权失败 (HTTP {resp.status_code})，请检查 Token",
                    status_code=resp.status_code,
                    error_kind="auth",
                )
            if resp.status_code == 404:
                return None if not expect_json else None
            if resp.status_code == 429 or resp.status_code >= 500:
                last_exc = MetaTubeError(
                    f"MetaTube 上游返回 HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    error_kind="rate_limit" if resp.status_code == 429 else "upstream_5xx",
                )
                if attempt < self.max_retries:
                    await asyncio.sleep(0.6 * (2**attempt))
                    continue
                raise last_exc
            if resp.status_code >= 400:
                raise MetaTubeError(
                    f"MetaTube 请求失败 (HTTP {resp.status_code})",
                    status_code=resp.status_code,
                    error_kind="http_error",
                )

            if not expect_json:
                content = resp.content
                if len(content) > max_bytes:
                    raise MetaTubeError("MetaTube 图片超过单图体积上限", error_kind="image_too_large")
                return content

            try:
                return resp.json()
            except ValueError as exc:
                raise MetaTubeError("MetaTube 返回了非 JSON 响应", error_kind="invalid_json") from exc

        if last_exc is not None:
            raise last_exc
        raise MetaTubeError("MetaTube 请求失败", error_kind="unknown")

    async def test_connection(self) -> Dict[str, Any]:
        """测试 MetaTube 连通性与鉴权状态。"""
        if not self.base_url:
            return {"ok": False, "latency_ms": 0, "message": "请先填写 MetaTube Server 地址"}
        t0 = time.monotonic()
        try:
            # 优先尝试根路径或搜索探针
            info_payload = None
            try:
                info_payload = await self._request("GET", "/", expect_json=True)
            except MetaTubeError as exc:
                if exc.error_kind == "auth":
                    raise
                info_payload = None

            search_payload = await self._request(
                "GET",
                "/v1/movies/search",
                params={"q": "SSIS-001", "fallback": "true"},
                expect_json=True,
            )
            latency_ms = int((time.monotonic() - t0) * 1000)
            version = ""
            if isinstance(info_payload, dict):
                d = _extract_data(info_payload)
                if isinstance(d, dict):
                    version = str(d.get("version") or d.get("server") or "")
            items = _extract_data(search_payload) if search_payload is not None else []
            count = len(items) if isinstance(items, list) else 0
            return {
                "ok": True,
                "latency_ms": latency_ms,
                "version": version,
                "sample_hits": count,
                "message": f"连接成功（{latency_ms}ms，搜索探针返回 {count} 条）",
            }
        except MetaTubeError as exc:
            latency_ms = int((time.monotonic() - t0) * 1000)
            return {
                "ok": False,
                "latency_ms": latency_ms,
                "error_kind": exc.error_kind,
                "message": str(exc),
            }

    async def search_movies(
        self, query: str, *, fallback: bool = True, provider: str = ""
    ) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {
            "q": query,
            "fallback": "true" if fallback else "false",
        }
        if provider:
            params["provider"] = provider
        payload = await self._request("GET", "/v1/movies/search", params=params, expect_json=True)
        data = _extract_data(payload)
        if not isinstance(data, list):
            return []
        return [item for item in data if isinstance(item, dict)]

    async def get_movie(
        self, provider: str, movie_id: str, *, lazy: bool = True
    ) -> Optional[Dict[str, Any]]:
        p_seg = quote(provider.strip(), safe="")
        id_seg = quote(movie_id.strip(), safe="")
        payload = await self._request(
            "GET",
            f"/v1/movies/{p_seg}/{id_seg}",
            params={"lazy": "true" if lazy else "false"},
            expect_json=True,
        )
        data = _extract_data(payload)
        return dict(data) if isinstance(data, dict) else None

    async def search_actor(
        self, name: str, *, fallback: bool = True, provider: str = ""
    ) -> List[Dict[str, Any]]:
        """调用 MetaTube Server 原生演员搜索接口 `GET /v1/actors/search`。"""
        q = (name or "").strip()
        if not q:
            return []
        params: Dict[str, Any] = {
            "q": q,
            "fallback": "true" if fallback else "false",
        }
        if provider:
            params["provider"] = provider
        try:
            payload = await self._request("GET", "/v1/actors/search", params=params, expect_json=True)
        except MetaTubeError:
            return []
        data = _extract_data(payload)
        if not isinstance(data, list):
            return []
        return [item for item in data if isinstance(item, dict)]

    async def fetch_actor_avatar_url(
        self, name: str, *, fallback: bool = True
    ) -> Dict[str, str]:
        """解析演员搜索结果，返回最佳头像 URL 以及可选的 provider/id（供 MetaTube 图片代理使用）。"""
        hits = await self.search_actor(name, fallback=fallback)
        if not hits:
            return {}
        target = (name or "").strip().lower()

        def _extract_img(item: Dict[str, Any]) -> str:
            imgs = item.get("images")
            if isinstance(imgs, list):
                for u in imgs:
                    if isinstance(u, str) and u.strip().startswith(("http://", "https://")):
                        return u.strip()
            for key in ("thumb_url", "avatar_url", "image_url", "thumb", "avatar"):
                val = item.get(key)
                if isinstance(val, str) and val.strip().startswith(("http://", "https://")):
                    return val.strip()
            return ""

        # 优先精确匹配姓名且带图，其次首个带图结果，最后兜底首项（走 provider/id 代理）
        chosen: Optional[Dict[str, Any]] = None
        for item in hits:
            iname = str(item.get("name") or "").strip().lower()
            if iname == target and _extract_img(item):
                chosen = item
                break
        if chosen is None:
            for item in hits:
                if _extract_img(item):
                    chosen = item
                    break
        if chosen is None:
            chosen = hits[0]

        return {
            "url": _extract_img(chosen),
            "provider": str(chosen.get("provider") or "").strip(),
            "id": str(chosen.get("id") or "").strip(),
        }

    async def fetch_actor_primary_image(
        self,
        provider: str,
        actor_id: str,
        *,
        url: str = "",
        quality: int = 90,
    ) -> Optional[bytes]:
        p_seg = quote(provider.strip(), safe="")
        id_seg = quote(actor_id.strip(), safe="")
        params: Dict[str, Any] = {
            "ratio": "1.0000",
            "pos": "0.25",
            "quality": str(max(50, min(100, int(quality)))),
        }
        if url:
            params["url"] = url
        try:
            data = await self._request(
                "GET",
                f"/v1/images/primary/{p_seg}/{id_seg}",
                params=params,
                expect_json=False,
            )
            return data if isinstance(data, (bytes, bytearray)) else None
        except MetaTubeError:
            return None

    async def fetch_primary_image(
        self,
        provider: str,
        movie_id: str,
        *,
        url: str = "",
        ratio: float = 0.6667,
        pos: float = 1.0,
        auto: bool = False,
        badge: str = "",
        quality: int = 90,
    ) -> Optional[bytes]:
        p_seg = quote(provider.strip(), safe="")
        id_seg = quote(movie_id.strip(), safe="")
        params: Dict[str, Any] = {
            "ratio": f"{ratio:.4f}",
            "pos": f"{pos:.2f}",
            "auto": "true" if auto else "false",
            "quality": str(max(50, min(100, int(quality)))),
        }
        if url:
            params["url"] = url
        if badge:
            params["badge"] = badge
        try:
            data = await self._request(
                "GET", f"/v1/images/primary/{p_seg}/{id_seg}", params=params, expect_json=False
            )
            return data if isinstance(data, (bytes, bytearray)) and len(data) > 64 else None
        except MetaTubeError:
            return None

    async def fetch_backdrop_image(
        self,
        provider: str,
        movie_id: str,
        *,
        url: str = "",
        quality: int = 90,
    ) -> Optional[bytes]:
        p_seg = quote(provider.strip(), safe="")
        id_seg = quote(movie_id.strip(), safe="")
        params: Dict[str, Any] = {"quality": str(max(50, min(100, int(quality))))}
        if url:
            params["url"] = url
        try:
            data = await self._request(
                "GET", f"/v1/images/backdrop/{p_seg}/{id_seg}", params=params, expect_json=False
            )
            return data if isinstance(data, (bytes, bytearray)) and len(data) > 64 else None
        except MetaTubeError:
            return None


def normalize_metatube_movie(raw: Dict[str, Any], fallback_code: str = "") -> Dict[str, Any]:
    """将 MetaTube 返回的影片详情转换为插件标准作品结构。"""
    number = str(raw.get("number") or raw.get("id") or fallback_code or "").strip().upper()
    title = str(raw.get("title") or number).strip()
    summary = str(raw.get("summary") or raw.get("plot") or "").strip()
    release_raw = str(raw.get("release_date") or raw.get("premiered") or "").strip()
    release_date = ""
    year: Optional[int] = None
    m_date = re.search(r"(\d{4})-(\d{2})-(\d{2})", release_raw)
    if m_date:
        release_date = f"{m_date.group(1)}-{m_date.group(2)}-{m_date.group(3)}"
        year = int(m_date.group(1))
    elif raw.get("year"):
        try:
            year = int(raw["year"])
        except (TypeError, ValueError):
            year = None

    runtime_min: Optional[int] = None
    if raw.get("runtime"):
        try:
            rv = int(raw["runtime"])
            if rv > 0:
                runtime_min = rv
        except (TypeError, ValueError):
            pass

    rating: Optional[float] = None
    score = raw.get("score") if raw.get("score") is not None else raw.get("rating")
    if score is not None:
        try:
            sv = float(score)
            if 0 < sv <= 5:
                # MetaTube 部分源为 5 分制，保留合理 10 分制转换或直接保留
                rating = round(sv * 2.0, 1)
            elif 5 < sv <= 10:
                rating = round(sv, 1)
        except (TypeError, ValueError):
            pass

    actors: List[Dict[str, Any]] = []
    seen_a = set()
    for a in raw.get("actors") or []:
        if isinstance(a, dict):
            name = str(a.get("name") or "").strip()
            thumb = str(a.get("thumb") or a.get("image") or "").strip() or None
        else:
            name = str(a or "").strip()
            thumb = None
        if name and name not in seen_a:
            seen_a.add(name)
            actors.append({"name": name, "role": None, "thumb": thumb})

    genres = [str(g).strip() for g in (raw.get("genres") or []) if str(g).strip()]
    cover_url = str(raw.get("big_cover_url") or raw.get("cover_url") or "").strip()
    thumb_url = str(raw.get("big_thumb_url") or raw.get("thumb_url") or cover_url).strip()
    maker = str(raw.get("maker") or raw.get("studio") or "").strip()
    label = str(raw.get("label") or "").strip()
    studio = maker or label

    return {
        "code": number,
        "provider": str(raw.get("provider") or "").strip(),
        "provider_id": str(raw.get("id") or number).strip(),
        "homepage": str(raw.get("homepage") or "").strip(),
        "title": title,
        "orig_title": str(raw.get("original_title") or title).strip(),
        "sort_title": number or title,
        "plot": summary,
        "release_date": release_date or None,
        "year": year,
        "runtime_min": runtime_min,
        "rating": rating,
        "studio": studio,
        "maker": maker or studio,
        "label": label,
        "director": str(raw.get("director") or "").strip(),
        "series": str(raw.get("series") or "").strip(),
        "genres": genres,
        "actors": actors,
        "cover_url": cover_url,
        "thumb_url": thumb_url,
        "preview_images": [str(u).strip() for u in (raw.get("preview_images") or [])[:6] if str(u).strip()],
    }
