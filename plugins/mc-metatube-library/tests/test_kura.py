"""Kura 藏经阁客户端测试：search 参数拼装、manul URL 拼装、直连不走代理、in_stock 映射、设置默认值。"""

import httpx
import pytest

from mc_metatube_library.kura import (
    DEFAULT_KURA_BASE_URL,
    DEFAULT_KURA_DOWNLOADER,
    DEFAULT_KURA_PAGE_SIZE,
    DEFAULT_KURA_SAVE_PATH,
    KuraClient,
    build_push_url,
    build_search_payload,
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


def test_push_url_manul_spelling_and_encoding():
    url = build_push_url(42, downloader="clouddrive", save_path="{section}/{category}")
    assert url.startswith("/api/v1/articles/download/manul?")
    assert "article_id=42" in url and "downloader=clouddrive" in url
    assert "save_path=%7Bsection%7D%2F%7Bcategory%7D" in url
    assert build_push_url("x1") == "/api/v1/articles/download/manul?article_id=x1"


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
    res = await client.push_download(42, downloader="clouddrive", save_path="{section}/{category}")
    assert res["ok"] is True and "/api/v1/articles/download/manul?" in seen["url"] and "article_id=42" in seen["url"]
    assert await client.categories() == {"websites": ["A"], "sections": ["藏经阁"], "categories": ["有码"]}
    assert (await client.test_connection())["ok"] is True
    await client.aclose()


def test_kura_ui_red_lines():
    html = open("web/index.html", encoding="utf-8").read()
    assert "<dialog" not in html and "position: fixed" not in html
    assert "--accent: #3b82f6" in html and "--mc-accent" not in html
    assert 'id="tab-kura"' in html and 'id="view-kura"' in html
    import re

    assert not re.search(r"X-API-Key['\"]?\s*[:=]\s*['\"][^'\"]+['\"]", html, re.IGNORECASE)
    assert not re.search(r"cfgKuraUrl['\"]?\)\.value\s*=\s*s\.kura_base_url\s*\|\|\s*['\"]https?://", html)
    assert not re.search(r"\b192\.168\.9\.\d{1,3}\b", html)
