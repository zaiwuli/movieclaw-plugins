"""Kura 藏经阁客户端测试：search 参数拼装、manul URL 拼装、直连不走代理、in_stock 映射、设置默认值。"""

import httpx
import pytest

from mc_metatube_library.kura import (
    DEFAULT_KURA_BASE_URL,
    DEFAULT_KURA_DOWNLOADER,
    DEFAULT_KURA_PAGE_SIZE,
    DEFAULT_KURA_SAVE_PATH,
    KuraClient,
    KuraError,
    build_push_url,
    build_search_payload,
    normalize_cover_path,
    normalize_kura_article,
)
from mc_metatube_library.pipeline import PluginSettings


def test_settings_kura_defaults():
    cfg = PluginSettings()
    assert cfg.kura_base_url == DEFAULT_KURA_BASE_URL == ""
    assert cfg.kura_api_key == ""
    assert cfg.kura_downloader == DEFAULT_KURA_DOWNLOADER == "clouddrive"
    assert cfg.kura_save_path == DEFAULT_KURA_SAVE_PATH == "{section}/{category}"
    assert cfg.kura_page_size == DEFAULT_KURA_PAGE_SIZE == 48


def test_search_payload_only_nonempty_filters_and_pagination():
    payload = build_search_payload(keyword=" SSIS-001 ", website=" JavDB ", section="", page=2, page_size=48)
    assert payload == {"page": 2, "page_size": 48, "website": "JavDB", "keyword": "SSIS-001"}
    assert build_search_payload()["page_size"] == 48
    assert build_search_payload(page=0, page_size=999)["page"] == 1
    assert build_search_payload(page=0, page_size=999)["page_size"] == 100  # Kura ArticleQuery le=100
    assert build_search_payload(date_range={"from": "2026-01-01", "to": "2026-12-31"})["date_range"] == {"from": "2026-01-01", "to": "2026-12-31"}


def test_push_url_uses_default_download_endpoint():
    url = build_push_url(42)
    assert url == "/api/v1/articles/download?article_id=42"
    assert "downloader=" not in url and "save_path=" not in url
    assert build_push_url("x1") == "/api/v1/articles/download?article_id=x1"


def test_normalize_in_stock_and_cover_and_magnet():
    item = normalize_kura_article({
        "id": 7, "title": "测试片", "match_number": "ABC-123", "website": "Site",
        "section": "藏经阁", "category": "有码", "size": 1024.5,
        "magnet": ["magnet:?xt=1", "magnet:?xt=2"], "publish_date": "2026-12-01T10:00:00",
        "in_stock": True, "in_library": False,
        "img_list": ["https://example.com/first.jpg", "https://example.com/second.jpg"],
    })
    assert item["in_stock"] is True and item["cover_url"] == "https://example.com/first.jpg"
    assert item["magnet_count"] == 2 and item["size_mib"] == 1024.5
    assert item["publish_date"] == "2026-12-01" and item["pushed"] is False
    assert normalize_kura_article({"id": 1})["in_stock"] is False
    assert normalize_kura_article({"id": 1, "img_list": [{"url": "https://x/a.jpg"}]})["cover_url"] == "https://x/a.jpg"


@pytest.mark.asyncio
async def test_client_direct_no_proxy_and_search_request():
    seen = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        seen["headers"] = dict(request.headers)
        seen["body"] = request.content.decode()
        return httpx.Response(200, json={"items": [{"id": 9, "title": "T", "in_stock": True, "img_list": ["https://x/1.jpg"]}], "total": 3})

    client = KuraClient("http://kura.example:8001/", api_key="secret-key", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    # 自建客户端直连：trust_env=False
    owned = KuraClient("http://kura.example:8001")
    assert owned._get_client().trust_env is False
    await owned.aclose()

    res = await client.search_articles(keyword="ABC", page=1, page_size=48, pushed_ids={9})
    assert seen["path"] == "/api/v1/articles/search"
    assert seen["headers"]["x-api-key"] == "secret-key"
    import json as _json
    assert _json.loads(seen["body"]) == {"page": 1, "page_size": 48, "keyword": "ABC"}
    assert res["total"] == 3 and res["items"][0]["in_stock"] is True and res["items"][0]["pushed"] is True
    await client.aclose()


@pytest.mark.asyncio
async def test_push_download_uses_manul_and_categories():
    seen = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        if request.url.path.endswith("/categories"):
            return httpx.Response(200, json={"code": 0, "data": [{"name": "A", "sections": [{"name": "藏经阁", "categories": [{"name": "有码"}]}]}]})
        return httpx.Response(200, json={"status": "ok"})

    client = KuraClient("http://kura.example:8001", api_key="k", http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    res = await client.push_download(42)
    assert res["ok"] is True and "/api/v1/articles/download?" in seen["url"] and "article_id=42" in seen["url"]
    assert "downloader=" not in seen["url"] and "save_path=" not in seen["url"]
    assert await client.categories() == {"websites": ["A"], "sections": ["藏经阁"], "categories": ["有码"]}
    assert (await client.test_connection())["ok"] is True
    await client.aclose()


def test_normalize_cover_path_and_ssrf_guard():
    rel = "/api/v1/img-proxy/?url=https%3A%2F%2Fimg.example.com%2Fa.jpg"
    assert normalize_cover_path(rel) == rel
    assert normalize_cover_path("https://img.example.com/a.jpg") == rel
    assert normalize_cover_path("//img.example.com/a.jpg") == rel
    # 拦截非预期协议、路径穿越与内网/回环 IP
    assert normalize_cover_path("") == ""
    assert normalize_cover_path("file:///etc/passwd") == ""
    assert normalize_cover_path("javascript:alert(1)") == ""
    assert normalize_cover_path("/api/v1/articles/search") == ""
    assert normalize_cover_path("/api/v1/img-proxy/../articles") == ""
    assert normalize_cover_path("http://127.0.0.1:8001/secret.jpg") == ""
    assert normalize_cover_path("http://10.0.0.5/secret.jpg") == ""
    assert normalize_cover_path("/api/v1/img-proxy/?url=http%3A%2F%2F127.0.0.1%2Fa.jpg") == ""
    assert normalize_cover_path("/api/v1/img-proxy/?url=http%3A%2F%2Flocalhost%2Fa.jpg") == ""


@pytest.mark.asyncio
async def test_fetch_image_proxy_and_guards():
    seen = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["api_key"] = request.headers.get("x-api-key")
        if "not-image" in str(request.url):
            return httpx.Response(200, content=b"<html>oops</html>", headers={"content-type": "text/html"})
        return httpx.Response(200, content=b"\xff\xd8\xff\xe0jpeg", headers={"content-type": "image/jpeg"})

    client = KuraClient(
        "http://kura.example:8001/",
        api_key="k-img",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    rel = "/api/v1/img-proxy/?url=https%3A%2F%2Fimg.example.com%2Fa.jpg"
    data, media_type = await client.fetch_image(rel)
    assert data.startswith(b"\xff\xd8\xff")
    assert media_type == "image/jpeg"
    assert seen["url"] == f"http://kura.example:8001{rel}"
    assert seen["api_key"] == "k-img"

    with pytest.raises(KuraError) as exc_ssrf:
        await client.fetch_image("http://127.0.0.1/internal.jpg")
    assert exc_ssrf.value.error_kind == "invalid_image_url"

    with pytest.raises(KuraError) as exc_non_img:
        await client.fetch_image("https://img.example.com/not-image.html")
    assert exc_non_img.value.error_kind == "invalid_image"
    await client.aclose()


def test_kura_ui_red_lines():
    html = open("web/index.html", encoding="utf-8").read()
    assert "<dialog" not in html and "position: fixed" not in html
    assert "--accent: #3b82f6" in html and "--mc-accent" not in html
    assert 'id="tab-kura"' in html and 'id="view-kura"' in html
    assert "保存 Kura 设置" in html
    assert "cfgKuraDownloader" not in html and "cfgKuraSavePath" not in html
    assert "/kura/image?src=" in html and "onerror=" in html
    import re

    assert not re.search(r"X-API-Key['\"]?\s*[:=]\s*['\"][^'\"]+['\"]", html, re.IGNORECASE)
    assert not re.search(r"cfgKuraUrl['\"]?\)\.value\s*=\s*s\.kura_base_url\s*\|\|\s*['\"]https?://", html)
    assert not re.search(r"\b192\.168\.9\.\d{1,3}\b", html)
