"""Aeterna 客户端与刮削兜底测试：归一化、搜索变体/分页筛选、在线串行、字段合并（全 mock）。"""

from __future__ import annotations

import asyncio
import io
import re
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock

import httpx
import pytest
from PIL import Image

from mc_metatube_library.aeterna import (
    DEFAULT_AETERNA_BASE_URL,
    DEFAULT_AETERNA_PAGE_SIZE,
    AeternaClient,
    AeternaError,
    extract_code_from_title,
    filter_sort_torrents,
    merge_work_fields,
    missing_key_fields,
    normalize_aeterna_movie,
    normalize_torrent_item,
)
from mc_metatube_library.mc_adapter import MovieClawAdapter, diagnose_library
from mc_metatube_library.pipeline import MetaTubeEngine, PluginSettings
from mc_metatube_library.storage import SplitKeyStorage
from tests.test_pipeline import FakeHostOps, FakePluginFiles
from tests.test_storage import Strict64KStore

RAW_MOVIE: Dict[str, Any] = {
    "number": "ABC-001",
    "title": "Original Title",
    "cn_title": "中文标题",
    "description": "en plot",
    "cn_description": "中文简介",
    "actors": [
        {"name": "Actor A", "cn_name": "演员甲", "aliases": [], "avatar": "http://192.168.31.2:7788/img/a.jpg"},
        {"name": "Actor B", "cn_name": "", "aliases": [], "avatar": ""},
    ],
    "images": {
        "poster": {"url": "http://192.168.31.2:7788/img/poster.jpg", "original": "", "source": "x"},
        "fanart": {"url": "http://192.168.31.2:7788/img/fanart.jpg", "original": "", "source": "x"},
        "thumb": {"url": "http://192.168.31.2:7788/img/thumb.jpg", "original": "", "source": "x"},
        "stills": [{"url": "http://192.168.31.2:7788/img/s1.jpg"}],
    },
    "release_date": "2024-01-02",
    "year": 2024,
    "duration": 120,
    "producer": "MakerX",
    "publisher": "LabelY",
    "series": "SeriesZ",
    "genres": ["剧情"],
    "score": 4.5,
    "detail_url": "http://example.test/detail",
    "source": "metadata",
}


def test_settings_aeterna_defaults_and_legacy_ignore():
    cfg = PluginSettings()
    assert cfg.aeterna_base_url == DEFAULT_AETERNA_BASE_URL == "http://192.168.31.2:7788"
    assert cfg.aeterna_api_key == ""
    assert cfg.aeterna_page_size == DEFAULT_AETERNA_PAGE_SIZE == 48
    # 旧 settings 残留字段被忽略不报错
    legacy = PluginSettings(**{"legacy_base_url": "http://x", "legacy_page_size": 10})
    assert legacy.aeterna_page_size == 48


def test_normalize_aeterna_movie():
    work = normalize_aeterna_movie(RAW_MOVIE)
    assert work["code"] == "ABC-001"
    assert work["provider"] == "aeterna"
    assert work["title"] == "中文标题"
    assert work["orig_title"] == "Original Title"
    assert work["plot"] == "中文简介"
    assert work["runtime_min"] == 120
    assert work["rating"] == 9.0
    assert work["maker"] == "MakerX" and work["label"] == "LabelY" and work["studio"] == "MakerX"
    assert work["actors"][0]["name"] == "演员甲"
    assert work["actors"][0]["thumb"].endswith("/a.jpg")
    assert work["poster_url"].endswith("/poster.jpg")
    assert work["fanart_url"].endswith("/fanart.jpg")
    assert work["cover_url"].endswith("/fanart.jpg")
    assert work["preview_images"] == ["http://192.168.31.2:7788/img/s1.jpg"]
    assert work["homepage"] == "http://example.test/detail"
    assert missing_key_fields(work) == []


def test_missing_and_merge_fields():
    sparse = normalize_aeterna_movie({"number": "ABC-001", "title": "T", "images": {}})
    assert set(missing_key_fields(sparse)) >= {"plot", "actors", "genres", "cover_url", "release_date"}
    merged = merge_work_fields(
        sparse,
        {
            "provider": "javbus",
            "title": "MT Title",
            "plot": "MT plot",
            "genres": ["类型"],
            "actors": [{"name": "演员甲", "thumb": None}],
            "cover_url": "https://img.example/c.jpg",
            "release_date": "2024-01-02",
        },
    )
    assert merged["provider"] == "aeterna"
    assert merged["title"] == "T"  # Aeterna 已有标题不被覆盖
    assert merged["plot"] == "MT plot"
    assert merged["genres"] == ["类型"]
    assert merged["actors"][0]["name"] == "演员甲"


def test_torrent_normalize_filter_sort():
    items = [
        normalize_torrent_item({"id": 1, "title": "[ABC-001] 中字", "size_mb": 2048, "seeders": 5,
                                "site": "s1", "chinese": True, "download_url": "magnet:?xt=urn:btih:aaa"}),
        normalize_torrent_item({"id": 2, "title": "ABC-002 4K", "size_mb": 8192, "seeders": 50,
                                "site": "s2", "uhd": True, "free": True, "download_url": "magnet:?xt=urn:btih:bbb"}),
    ]
    assert items[0]["code"] == "ABC-001"
    assert extract_code_from_title("xyz ABC001 1080p") == "ABC-001"
    assert [i["id"] for i in filter_sort_torrents(items)] == [2, 1]
    assert [i["id"] for i in filter_sort_torrents(items, only_chinese=True)] == [1]
    assert [i["id"] for i in filter_sort_torrents(items, site="s2", sort="size_asc")] == [2]


@pytest.mark.asyncio
async def test_client_scrape_404_and_busy_and_auth_header():
    seen: Dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["key"] = request.headers.get("x-api-key")
        if "TEST-000" in str(request.url):
            return httpx.Response(404, json={"code": 404, "message": "未找到", "data": None})
        if "online=false" not in str(request.url):
            return httpx.Response(503, headers={"Retry-After": "3"}, json={"code": 503})
        return httpx.Response(200, json={"code": 0, "data": RAW_MOVIE})

    client = AeternaClient(
        "http://192.168.31.2:7788",
        api_key="test-key",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    assert await client.scrape("TEST-000", online=False) is None
    raw = await client.scrape("ABC-001", online=False)
    assert raw and raw["number"] == "ABC-001"
    assert seen["key"] == "test-key"
    with pytest.raises(AeternaError) as exc:
        await client.scrape("ABC-001", online=True)
    assert exc.value.error_kind == "busy"
    assert exc.value.retry_after == 3.0
    # 直连不走代理
    owned = AeternaClient("http://192.168.31.2:7788")
    assert owned._get_client()._trust_env is False
    await owned.aclose()


@pytest.mark.asyncio
async def test_client_search_variant_fallback():
    calls: List[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        kw = request.url.params.get("keyword", "")
        calls.append(kw)
        if kw == "ABC":
            return httpx.Response(200, json={"code": 0, "data": [
                {"id": 1, "title": "[ABC-001] title", "size_mb": 100, "seeders": 1, "site": "s",
                 "download_url": "magnet:?xt=urn:btih:aaa"},
                {"id": 2, "title": "[ABC-999] other", "size_mb": 100, "seeders": 9, "site": "s",
                 "download_url": "magnet:?xt=urn:btih:bbb"},
            ]})
        return httpx.Response(200, json={"code": 0, "data": []})

    client = AeternaClient(
        "http://192.168.31.2:7788",
        api_key="k",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    items = await client.search_torrents("ABC-001")
    assert calls == ["ABC-001", "ABC001", "ABC"]
    assert [i["id"] for i in items] == [1]


@pytest.mark.asyncio
async def test_client_fetch_image_same_origin_only():
    jpeg = b"\xff\xd8\xff" + b"x" * 100

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=jpeg, headers={"content-type": "image/jpeg"})

    client = AeternaClient(
        "http://192.168.31.2:7788",
        api_key="k",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    content, media = await client.fetch_image("http://192.168.31.2:7788/img/p.jpg")
    assert content == jpeg and media == "image/jpeg"
    with pytest.raises(AeternaError):
        await client.fetch_image("http://192.168.31.3:7788/img/p.jpg")
    with pytest.raises(AeternaError):
        await client.fetch_image("https://evil.example/p.jpg")


def _make_engine(tmp_path: Path) -> MetaTubeEngine:
    lib = {"id": 1, "name": "测试", "kind": "video", "root_paths": [str(tmp_path)]}
    ops = FakeHostOps({1: lib}, {})
    files = FakePluginFiles([tmp_path], tmp_path / "private")
    return MetaTubeEngine(SplitKeyStorage(Strict64KStore()), MovieClawAdapter(ops, files))


@pytest.mark.asyncio
async def test_engine_search_pagination(tmp_path: Path):
    engine = _make_engine(tmp_path)
    await engine.update_settings({"aeterna_api_key": "k"})

    class FakeClient:
        async def search_torrents(self, keyword: str):
            return [
                normalize_torrent_item({"id": i, "title": f"ABC-00{i}", "size_mb": 100 * i,
                                        "seeders": i, "site": "s1" if i % 2 else "s2",
                                        "chinese": i % 2 == 1, "download_url": "magnet:?x"})
                for i in range(1, 8)
            ]

        async def aclose(self):
            return None

    engine._make_aeterna_client = lambda cfg: FakeClient()  # type: ignore[method-assign]
    res = await engine.search_aeterna(keyword="ABC", page=2, page_size=3)
    assert res["total"] == 7 and res["has_more"] is True
    assert [i["seeders"] for i in res["items"]] == [4, 3, 2]
    assert res["sites"] == ["s1", "s2"]
    res2 = await engine.search_aeterna(keyword="ABC", only_chinese=True, page=1, page_size=10)
    assert res2["total"] == 4


@pytest.mark.asyncio
async def test_online_scrape_serialized_and_busy_retry(tmp_path: Path, monkeypatch):
    engine = _make_engine(tmp_path)
    cfg = PluginSettings(aeterna_api_key="k")
    state = {"active": 0, "max_active": 0, "online_calls": 0}

    class FakeClient:
        async def scrape(self, code: str, *, online: bool = False):
            if not online:
                return None
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
            state["online_calls"] += 1
            try:
                await asyncio.sleep(0.02)
                if state["online_calls"] == 1:
                    raise AeternaError("busy", status_code=503, error_kind="busy", retry_after=0.01)
                return dict(RAW_MOVIE, number=code)
            finally:
                state["active"] -= 1

        async def aclose(self):
            return None

    engine._make_aeterna_client = lambda c: FakeClient()  # type: ignore[method-assign]
    results = await asyncio.gather(
        engine._scrape_aeterna_normalized("ABC-001", cfg),
        engine._scrape_aeterna_normalized("ABC-002", cfg),
    )
    assert all(r[0] is not None for r in results)
    assert state["max_active"] == 1  # 联网单槽串行


def _jpeg_bytes() -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (800, 538), color=(40, 110, 220)).save(buf, format="JPEG")
    return buf.getvalue()


@pytest.mark.asyncio
async def test_scrape_aeterna_primary_metatube_merge_fallback(tmp_path: Path):
    engine = _make_engine(tmp_path)
    await engine.update_settings({"aeterna_api_key": "k", "metatube_url": "http://mt.example:8080"})
    cfg = await engine.get_settings()
    diag = diagnose_library({"id": 1, "name": "测试", "kind": "video", "root_paths": [str(tmp_path)]})
    rec: Dict[str, Any] = {"mc_library_id": 1, "mc_item_id": 11, "norm_code": "ABC-001",
                           "file_path": str(tmp_path / "ABC-001.mp4"), "status": "pending"}

    sparse = dict(RAW_MOVIE, cn_title="", title="Original Title", cn_description="", description="",
                  genres=[], images=RAW_MOVIE["images"])

    class FakeAeterna:
        async def scrape(self, code: str, *, online: bool = False):
            return sparse

        async def fetch_image(self, src: str):
            return _jpeg_bytes(), "image/jpeg"

        async def aclose(self):
            return None

    class FakeMT:
        async def search_movies(self, code: str, *, fallback: bool = True):
            return [{"provider": "javbus", "id": "ABC-001", "number": "ABC-001"}]

        async def get_movie(self, provider: str, movie_id: str, *, lazy: bool = True):
            return {"number": "ABC-001", "title": "MT Title", "summary": "MT 简介",
                    "genres": ["剧情"], "provider": provider, "id": movie_id}

    engine._make_aeterna_client = lambda c: FakeAeterna()  # type: ignore[method-assign]
    engine._ensure_work_actor_avatars = AsyncMock()  # type: ignore[method-assign]
    engine._write_sidecars_and_refresh = AsyncMock(  # type: ignore[method-assign]
        return_value={"written_nfo": True, "written_poster": True, "written_fanart": True,
                      "skipped_reason": "", "refreshed": True}
    )
    outcome = await engine._scrape_record_with_metatube(
        1, rec, {}, diag, cfg, FakeMT(), force=True  # type: ignore[arg-type]
    )
    assert outcome["kind"] == "ready"
    work = outcome["work"]
    assert work["meta_source"] == "aeterna+metatube"
    assert work["provider"] == "aeterna"
    assert work["plot"] == "MT 简介"  # Aeterna 缺简介，MetaTube 补
    assert work["genres"] == ["剧情"]
    assert work["actors"][0]["name"] == "演员甲"  # Aeterna 演员优先
    assert rec["status"] == "ready"


@pytest.mark.asyncio
async def test_scrape_unconfigured_aeterna_keeps_metatube(tmp_path: Path):
    engine = _make_engine(tmp_path)
    cfg = PluginSettings()  # 未配置 Aeterna Key
    diag = diagnose_library({"id": 1, "name": "测试", "kind": "video", "root_paths": [str(tmp_path)]})
    rec: Dict[str, Any] = {"mc_library_id": 1, "mc_item_id": 12, "norm_code": "ABC-001",
                           "file_path": str(tmp_path / "ABC-001.mp4"), "status": "pending"}

    class FakeMT:
        async def search_movies(self, code: str, *, fallback: bool = True):
            return [{"provider": "javbus", "id": "ABC-001", "number": "ABC-001"}]

        async def get_movie(self, provider: str, movie_id: str, *, lazy: bool = True):
            return {"number": "ABC-001", "title": "MT Title", "summary": "简介",
                    "genres": ["剧情"], "provider": provider, "id": movie_id,
                    "actors": [{"name": "演员甲"}], "release_date": "2024-01-02",
                    "cover_url": "https://pics.dmm.co.jp/x.jpg"}

    engine._fetch_and_cache_images = AsyncMock(return_value=(b"x", b"y", 1))  # type: ignore[method-assign]
    engine._ensure_work_actor_avatars = AsyncMock()  # type: ignore[method-assign]
    engine._write_sidecars_and_refresh = AsyncMock(  # type: ignore[method-assign]
        return_value={"written_nfo": True, "written_poster": False, "written_fanart": False,
                      "skipped_reason": "", "refreshed": True}
    )
    outcome = await engine._scrape_record_with_metatube(
        1, rec, {}, diag, cfg, FakeMT(), force=True  # type: ignore[arg-type]
    )
    assert outcome["kind"] == "ready"
    assert outcome["work"]["meta_source"] == "metatube"


def test_aeterna_ui_red_lines():
    html = (Path(__file__).resolve().parent.parent / "web" / "index.html").read_text(encoding="utf-8")
    assert 'id="tab-aeterna"' in html and 'id="view-aeterna"' in html
    assert "保存 Aeterna 设置" in html
    assert "/aeterna/torrents?" in html and "/aeterna/poster?code=" in html
    assert "复制磁力" in html and "copyAeternaMagnet" in html
    assert not re.search(r"cfgAeternaUrl['\"]?\)\.value\s*=\s*s\.aeterna_base_url\s*\|\|\s*['\"]https?://", html)
