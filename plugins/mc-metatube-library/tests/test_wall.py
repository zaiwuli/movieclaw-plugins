"""Pagination, cache consistency and payload checks against FastAPI."""
import asyncio
from statistics import median
from time import perf_counter
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI

from mc_metatube_library import build_router
from mc_metatube_library.mc_adapter import MovieClawAdapter
from mc_metatube_library.pipeline import MetaTubeEngine
from mc_metatube_library.storage import SplitKeyStorage
from tests.test_pipeline import FakeHostOps, FakePluginFiles
from tests.test_storage import Strict64KStore


def make_engine(tmp_path):
    lib = {"id": 1, "name": "测试", "kind": "video", "root_paths": [str(tmp_path)]}
    ops = FakeHostOps({1: lib}, {})
    files = FakePluginFiles([tmp_path], tmp_path / "private")
    return MetaTubeEngine(SplitKeyStorage(Strict64KStore()), MovieClawAdapter(ops, files))


@pytest.mark.asyncio
async def test_wall_1000_works(tmp_path, monkeypatch):
    engine = make_engine(tmp_path)
    storage = engine.storage
    await engine.bind_library({"mc_library_id": 1})
    items = []
    plot = "完整作品简介" * 150
    for i in range(1000):
        wid = f"ABC-{i:04d}"
        await storage.save_work(wid, {
            "code": wid, "title": f"长片标题 {i}", "plot": plot, "updated_at": i,
            "actors": [{"name": f"演员{(i+j)%100}"} for j in range(5)],
            "genres": ["剧情", "科幻"], "maker": f"厂牌{i%50}", "series": f"系列{i%70}",
        })
        items.append({"mc_item_id": i+1, "mc_library_id": 1, "work_id": wid,
                      "file_path": f"/media/{wid}.mp4", "status": "ready", "has_csub": i%2 == 0})
    await storage.save_items_batch(1, items)
    await storage.save_item(1, 1001, {"status": "failed"})
    for obj, name in [(storage, "list_works"), (engine.image_cache, "list_cached_names")]:
        monkeypatch.setattr(obj, name, AsyncMock(wraps=getattr(obj, name)))
    for name in ("list_attempts", "get_logs", "get_jobs"):
        monkeypatch.setattr(storage, name, AsyncMock(wraps=getattr(storage, name)))
    app = FastAPI()
    app.include_router(build_router(engine))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        start = perf_counter()
        response = await client.get("/state")
        cold = (perf_counter()-start)*1000
        state = response.raise_for_status().json()
        assert len(response.content) < 60 * 1024
        assert state["works_total"] == 1000 and state["works_has_more"] is True
        assert len(state["works"]) == 48 and state["pending_count"] == 1
        assert {"jobs", "logs", "pending", "actor_aliases"}.isdisjoint(state)
        assert all({"items", "plot", "genres"}.isdisjoint(w) and len(w["actors"]) == 3 for w in state["works"])
        assert state["works"][0]["actors"][0] == "演员99"
        page_url = "/works?offset=48&limit=48&include_facets=false"
        page = (await client.get(page_url)).raise_for_status().json()
        assert "facets" not in page and page["offset"] == page["limit"] == len(page["works"]) == 48
        assert len({w["work_id"] for w in state["works"] + page["works"]}) == 96
        assert page["works"][0]["work_id"] == "ABC-0951"
        assert (await client.get("/works?limit=201")).status_code == 422
        assert (await client.get("/works?offset=-1")).status_code == 422
        assert (await client.get("/works/missing")).status_code == 404
        detail = (await client.get("/works/ABC-0999")).raise_for_status().json()
        assert detail["plot"] == plot and len(detail["actors"]) == 5
        assert "avatar_url" in detail["actors"][4] and detail["items"][0]["file_path"] == "/media/ABC-0999.mp4"
        assert (await client.get("/works?compact=false&limit=1")).json()["works"][0] == detail
        assert (await client.get("/works?q=abc-0002&actor=演员6&only_csub=true")).json()["total"] == 1
        assert (await client.get("/works?offset=999")).json()["has_more"] is False
        print(f"1000 works, state={len(response.content)}B, cold={cold:.2f}ms")
        for url in ("/state", page_url, "/works?actor=演员32", "/works/ABC-0999"):
            times = []
            for _ in range(10):
                start = perf_counter()
                (await client.get(url)).raise_for_status()
                times.append((perf_counter()-start)*1000)
            print(f"{url} warm median={median(times):.2f}ms")
        assert storage.list_works.await_count == engine.image_cache.list_cached_names.await_count == 1
        for name in ("list_attempts", "get_logs", "get_jobs"):
            getattr(storage, name).assert_not_awaited()
        await storage.save_work("ABC-0999", {"title": "已修改"})
        assert (await engine.get_work_detail("ABC-0999"))["title"] == "已修改"
        # v0.1.13 O(1) 原地增量更新：写作品不触发全量重读，IPC 计数保持 1 (+0)
        assert storage.list_works.await_count == engine.image_cache.list_cached_names.await_count == 1
        await storage.save_items_batch(1, [dict(items[0], status="missing")])
        assert (await engine.get_wall_works())["total"] == 999
        assert storage.list_works.await_count == 1
        await engine.unbind_library(1)
        assert (await engine.get_wall_works())["total"] == 0
        assert await engine.get_work_detail("ABC-0999") is None
        assert storage.list_works.await_count == 1


@pytest.mark.asyncio
async def test_v0113_permanent_cache_o1_patches_no_retry_storm_and_single_round_refresh(tmp_path, monkeypatch):
    """v0.1.13 4 项防回归：
    1) time.monotonic() 前进 3600s 缓存永不过期（list_works 仍为 1 次）；
    2) 冷加载期间并发写无 while True 重拉风暴（list_works 仅 1 次且新数据不丢）；
    3) 写新作品/新条目/新海报/新头像/改别名均为 O(1) 原地增量更新（list_works/images/avatars +0）；
    4) GET /state?refresh=true 强制重建缓存且 1 轮全并发执行。
    """
    from mc_metatube_library import pipeline as pipeline_mod
    from mc_metatube_library.images import actor_avatar_key

    engine = make_engine(tmp_path)
    store = engine.storage
    await engine.bind_library({"mc_library_id": 1})
    await store.save_item(1, 1, {"work_id": "A", "status": "ready"})

    # 2) 冷加载期间发生并发写操作：验证 list_works 仅调用 1 次且并发写入被原地 replay 不丢失
    orig_list_works = store.list_works
    list_works_calls = 0

    async def read_during_concurrent_write():
        nonlocal list_works_calls
        list_works_calls += 1
        res = await orig_list_works()
        if list_works_calls == 1:
            await store.save_work("A", {"code": "A", "title": "冷加载并发写入", "actors": [{"name": "小张"}]})
        return res

    monkeypatch.setattr(store, "list_works", read_during_concurrent_write)
    monkeypatch.setattr(engine.image_cache, "list_cached_names", AsyncMock(wraps=engine.image_cache.list_cached_names))
    monkeypatch.setattr(engine.image_cache, "list_cached_avatars", AsyncMock(wraps=engine.image_cache.list_cached_avatars))

    results = await asyncio.gather(*(engine.get_wall_works() for _ in range(12)))
    assert list_works_calls == 1, f"冷加载期间并发写不应触发重拉风暴，实际 list_works={list_works_calls}"
    assert all(page["total"] == 1 for page in results)
    assert (await engine.get_work_detail("A"))["title"] == "冷加载并发写入"
    assert engine.image_cache.list_cached_names.await_count == 1
    assert engine.image_cache.list_cached_avatars.await_count == 1

    # 1) 模拟 time.monotonic() 前进 3,600 秒：重型缓存依然热命中，list_works 保持 1 次
    base_now = pipeline_mod.time.monotonic()
    fake_now = [base_now + 3600.0]
    monkeypatch.setattr(pipeline_mod.time, "monotonic", lambda: fake_now[0])
    state_after_1h = await engine.get_full_state()
    assert state_after_1h["works_total"] == 1
    assert list_works_calls == 1
    assert engine.image_cache.list_cached_names.await_count == 1
    assert engine.image_cache.list_cached_avatars.await_count == 1

    # 3) 写新作品、新条目、新海报、新头像、改别名 -> O(1) 原地更新，IPC 计数全部 +0
    await store.save_work("B", {"code": "B", "title": "增量新片", "actors": [{"name": "小张"}], "image_version": 2})
    await store.save_item(1, 2, {"work_id": "B", "status": "ready"})
    await engine.image_cache.save("B", "poster", 2, b"\xff\xd8\xff\xd9")
    akey = actor_avatar_key("张三")
    await engine.image_cache.save_avatar(akey, b"\xff\xd8\xff\xd9")
    await store.save_actor_aliases({"小张": "张三"})

    assert list_works_calls == 1
    assert engine.image_cache.list_cached_names.await_count == 1
    assert engine.image_cache.list_cached_avatars.await_count == 1

    wall_filtered = await engine.get_wall_works(actor="张三")
    assert wall_filtered["total"] == 2
    detail_b = await engine.get_work_detail("B")
    assert detail_b is not None
    assert detail_b["has_poster"] is True
    assert detail_b["actors"][0]["name"] == "张三"
    assert detail_b["actors"][0]["avatar_url"] == f"/api/v1/plugins/mc-metatube-library/actors/{akey}/avatar"

    # 4) GET /state?refresh=true 强制重建缓存且 1 轮全并发执行
    started_concurrent = []
    barrier = asyncio.Event()
    orig_get_settings = engine.get_settings
    orig_list_video_libs = engine.adapter.list_video_libraries

    async def tracked_works():
        nonlocal list_works_calls
        list_works_calls += 1
        started_concurrent.append("works")
        if len(started_concurrent) >= 3:
            barrier.set()
        await asyncio.wait_for(barrier.wait(), timeout=1.0)
        return await orig_list_works()

    async def tracked_settings():
        started_concurrent.append("settings")
        if len(started_concurrent) >= 3:
            barrier.set()
        await asyncio.wait_for(barrier.wait(), timeout=1.0)
        return await orig_get_settings()

    async def tracked_mc_libs():
        started_concurrent.append("mc_libs")
        if len(started_concurrent) >= 3:
            barrier.set()
        await asyncio.wait_for(barrier.wait(), timeout=1.0)
        return await orig_list_video_libs()

    monkeypatch.setattr(store, "list_works", tracked_works)
    monkeypatch.setattr(engine, "get_settings", tracked_settings)
    monkeypatch.setattr(engine.adapter, "list_video_libraries", tracked_mc_libs)

    app = FastAPI()
    app.include_router(build_router(engine))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        refreshed = (await client.get("/state?refresh=true")).raise_for_status().json()
        assert refreshed["works_total"] == 2
        assert list_works_calls == 2
        assert set(started_concurrent) == {"works", "settings", "mc_libs"}


@pytest.mark.asyncio
async def test_prewarm_wall_cache_hits_hot_memory_on_first_state(tmp_path, monkeypatch):
    engine = make_engine(tmp_path)
    await engine.bind_library({"mc_library_id": 1})
    await engine.storage.save_work("PRE-001", {"code": "PRE-001", "title": "预热影片"})
    await engine.storage.save_item(1, 1, {"work_id": "PRE-001", "status": "ready"})

    monkeypatch.setattr(engine.storage, "list_works", AsyncMock(wraps=engine.storage.list_works))
    monkeypatch.setattr(engine.adapter, "list_video_libraries", AsyncMock(wraps=engine.adapter.list_video_libraries))

    warm = await engine.prewarm_wall_cache()
    assert warm["warmed"] is True and warm["works"] == 1
    assert engine.storage.list_works.await_count == 1
    assert engine.adapter.list_video_libraries.await_count == 1

    # 首次调用 get_full_state 直接命中预热热内存：0 次额外 IPC
    state = await engine.get_full_state()
    assert state["works_total"] == 1
    assert engine.storage.list_works.await_count == 1
    assert engine.adapter.list_video_libraries.await_count == 1
