"""核心流水线端到端测试：并发刮削、旧 NFO 复用、.movieclaw-cloud 隐藏目录旁车、无本地根降级与 UI 硬红线断言。"""

from __future__ import annotations

import asyncio
import io
import os
import re
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest
from PIL import Image

from mc_metatube_library.images import PrivateImageCache
from mc_metatube_library.mc_adapter import MovieClawAdapter, diagnose_library
from mc_metatube_library.pipeline import MetaTubeEngine
from mc_metatube_library.storage import SplitKeyStorage
from tests.test_storage import Strict64KStore


def _make_jpeg_bytes(width: int = 800, height: int = 538, color: tuple[int, int, int] = (40, 110, 220)) -> bytes:
    buf = io.BytesIO()
    img = Image.new("RGB", (width, height), color=color)
    img.save(buf, format="JPEG", quality=85)
    img.close()
    return buf.getvalue()


class FakePluginFiles:
    """模拟 MovieClaw PLUGIN_FILES 沙箱：仅允许读写允许根目录与插件私有目录下的路径。"""

    def __init__(self, allowed_roots: List[Path], private_dir: Path) -> None:
        self.private_dir = Path(os.path.realpath(private_dir))
        self.private_dir.mkdir(parents=True, exist_ok=True)
        self.allowed_roots = [self.private_dir, *(Path(os.path.realpath(r)) for r in allowed_roots)]

    def _check(self, path: str) -> Path:
        real = Path(os.path.realpath(path))
        for root in self.allowed_roots:
            if real == root or real.is_relative_to(root):
                return real
        raise PermissionError(f"无权访问 {path}")

    def path(self, alias: str, *parts: str) -> str:
        assert alias == "plugin"
        return str(self.private_dir.joinpath(*parts))

    async def exists(self, path: str) -> bool:
        return self._check(path).exists()

    async def makedirs(self, path: str) -> None:
        self._check(path).mkdir(parents=True, exist_ok=True)

    async def open(self, path: str, mode: str = "rb") -> Any:
        real = self._check(path)
        return open(real, mode)

    async def rename(self, src: str, dst: str) -> None:
        os.replace(self._check(src), self._check(dst))

    async def listdir(self, path: str) -> List[str]:
        return sorted(os.listdir(self._check(path)))

    async def remove(self, path: str) -> None:
        real = self._check(path)
        if real.is_dir():
            import shutil

            shutil.rmtree(real)
        else:
            real.unlink()


class FakeHostOps:
    """模拟 MovieClaw HOST_OPS。"""

    def __init__(self, libraries: Dict[int, Dict[str, Any]], items_by_lib: Dict[int, List[Dict[str, Any]]]) -> None:
        self.libraries = libraries
        self.items_by_lib = items_by_lib
        self.refreshed_items: List[tuple[int, int]] = []
        self.refreshed_libs: List[int] = []
        self.get_item_calls: List[tuple[int, int]] = []
        self.list_item_calls: List[tuple[int, int, int]] = []

    async def call(self, op_id: str, arguments: Dict[str, Any] | None = None) -> Any:
        args = arguments or {}
        if op_id == "library.list":
            kind = args.get("kind")
            libs = list(self.libraries.values())
            return [l for l in libs if not kind or l.get("kind") == kind]
        if op_id == "library.get":
            return self.libraries[int(args["library_id"])]
        if op_id == "library.items.list":
            lid = int(args["library_id"])
            offset = int(args.get("offset") or 0)
            limit = int(args.get("limit") or 200)
            self.list_item_calls.append((lid, offset, limit))
            rows = self.items_by_lib.get(lid, [])
            return [
                {"media_item_id": r["media_item_id"], "title": r["title"]}
                for r in rows[offset : offset + limit]
            ]
        if op_id == "library.items.get":
            lid = int(args["library_id"])
            iid = int(args["media_item_id"])
            self.get_item_calls.append((lid, iid))
            for r in self.items_by_lib.get(lid, []):
                if int(r["media_item_id"]) == iid:
                    return r
            raise KeyError(iid)
        if op_id == "library.items.refresh-metadata":
            self.refreshed_items.append((int(args["library_id"]), int(args["media_item_id"])))
            return {"started": True}
        if op_id == "library.metadata.refresh-library":
            self.refreshed_libs.append(int(args["library_id"]))
            return {"started": True}
        raise NotImplementedError(op_id)


def _build_mock_mt_transport(tracker: Dict[str, Any]) -> httpx.MockTransport:
    sample_jpeg = _make_jpeg_bytes(800, 538)

    async def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/":
            return httpx.Response(200, json={"data": {"version": "1.2.0-mock"}})
        if path == "/v1/movies/search":
            q = (request.url.params.get("q") or "").upper()
            tracker["active"] += 1
            tracker["max_active"] = max(tracker["max_active"], tracker["active"])
            try:
                await asyncio.sleep(0.05)
                if q == "AMBIG-001":
                    return httpx.Response(
                        200,
                        json={
                            "data": [
                                {"id": "AMBIG-001A", "number": "AMBIG-001A", "title": "候选 A", "provider": "FANZA"},
                                {"id": "AMBIG-001B", "number": "AMBIG-001B", "title": "候选 B", "provider": "FANZA"},
                            ]
                        },
                    )
                if q == "MISS-404":
                    return httpx.Response(200, json={"data": []})
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "id": q,
                                "number": q,
                                "title": f"{q} 标题",
                                "provider": "FANZA",
                                "thumb_url": f"http://mock.metatube.local/img/{q}.jpg",
                            }
                        ]
                    },
                )
            finally:
                tracker["active"] -= 1

        if path.startswith("/v1/movies/FANZA/"):
            code = path.split("/")[-1]
            return httpx.Response(
                200,
                json={
                    "data": {
                        "id": code,
                        "number": code,
                        "title": f"{code} 精选中文片名",
                        "summary": f"{code} 的详细剧情介绍",
                        "provider": "FANZA",
                        "score": 4.6,
                        "runtime": 120,
                        "maker": "S1 NO.1 STYLE",
                        "series": "测试合集",
                        "director": "测试导演",
                        "actors": ["鬼頭桃菜", "河北彩花"],
                        "genres": ["单体作品", "高画质"],
                        "release_date": "2024-05-20T00:00:00Z",
                        "cover_url": f"http://mock.metatube.local/img/{code}.jpg",
                        "thumb_url": f"http://mock.metatube.local/img/{code}.jpg",
                    }
                },
            )

        if path.startswith("/v1/images/") or path.startswith("/img/"):
            return httpx.Response(200, content=sample_jpeg, headers={"content-type": "image/jpeg"})

        return httpx.Response(404, json={"error": "not found"})

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_concurrency_and_cloud_hidden_sidecar_pipeline(tmp_path: Path) -> None:
    empty_local_root = tmp_path / "cloud_lib_root"
    empty_local_root.mkdir()
    private_dir = tmp_path / "plugin_private"

    # 构造 6 条 cloud-115 虚拟路径条目（磁盘上不存在任何视频本体！）
    items = []
    for i in range(1, 7):
        code = f"SSIS-{i:03d}"
        vpath = str(empty_local_root / ".movieclaw-cloud" / "1" / "test_115" / f"{code}.mp4")
        items.append(
            {
                "media_item_id": i,
                "title": f"{code}.mp4",
                "files": [
                    {
                        "id": 100 + i,
                        "file_path": vpath,
                        "file_name": f"{code}.mp4",
                        "size_bytes": 0,
                        "cloud": {"account_id": 1, "remote_id": f"r{i}"},
                    }
                ],
            }
        )

    libs = {
        1: {
            "id": 1,
            "name": "115 私密视频库",
            "kind": "video",
            "root_paths": [str(empty_local_root)],
            "cloud_folders": [{"id": 1, "account_id": 1, "display_path": "/test_115"}],
            "generate_thumbnails": True,
        }
    }

    tracker = {"active": 0, "max_active": 0}
    http_client = httpx.AsyncClient(transport=_build_mock_mt_transport(tracker))
    try:
        storage = SplitKeyStorage(Strict64KStore())
        ops = FakeHostOps(libs, {1: items})
        files = FakePluginFiles([empty_local_root], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(
            storage,
            adapter,
            image_cache=PrivateImageCache(files),
            http_client=http_client,
        )
        await engine.update_settings(
            {"metatube_url": "http://mock.metatube.local", "concurrency": 3, "jitter_ms": 0}
        )
        summary = await engine.sync_and_scrape_library(1)

        assert summary["diagnosis"]["source_mode"] == "cloud_hidden_sidecar"
        assert summary["diagnosis"]["health_status"] == "ready_native"
        assert summary["stats"]["scraped"] == 6
        assert summary["stats"]["sidecars_written"] == 6
        assert summary["stats"]["native_refreshed"] == 6
        # 验证并发上限受控且真正发生了并发
        assert 2 <= tracker["max_active"] <= 3

        # 验证 .movieclaw-cloud 隐藏目录真实写出了旁车（但没有视频本体）
        sidecar_dir = empty_local_root / ".movieclaw-cloud" / "1" / "test_115"
        assert not (sidecar_dir / "SSIS-001.mp4").exists()
        assert (sidecar_dir / "SSIS-001.nfo").is_file()
        assert (sidecar_dir / "SSIS-001-poster.jpg").is_file()
        assert (sidecar_dir / "SSIS-001-fanart.jpg").is_file()
        assert "SSIS-001 精选中文片名" in (sidecar_dir / "SSIS-001.nfo").read_text(encoding="utf-8")
        assert len(ops.refreshed_items) == 6

        # 验证女优别名归一：鬼頭桃菜 -> 三上悠亚，河北彩花 -> 河北彩伽
        wall = await engine.get_wall_works(mc_library_id=1, compact=False)
        assert wall["total"] == 6
        actor_names = [a["name"] for a in wall["works"][0]["actors"]]
        assert "三上悠亚" in actor_names
        assert "河北彩伽" in actor_names
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_local_nfo_reuse_and_no_root_cloud_degradation(tmp_path: Path) -> None:
    local_root = tmp_path / "local_lib"
    local_root.mkdir()
    private_dir = tmp_path / "private_dir"

    # 本地库：提前放置 MDCx 旧 NFO + 海报
    (local_root / "ABP-123.nfo").write_text(
        """<?xml version="1.0" encoding="utf-8"?>
<movie>
  <title>ABP-123 旧本地NFO标题</title>
  <num>ABP-123</num>
  <plot>本地既有简介</plot>
  <year>2023</year>
  <actor><name>本地女优</name></actor>
</movie>""",
        encoding="utf-8",
    )
    (local_root / "ABP-123-poster.jpg").write_bytes(_make_jpeg_bytes(400, 600))

    libs = {
        2: {
            "id": 2,
            "name": "本地视频库",
            "kind": "video",
            "root_paths": [str(local_root)],
            "cloud_folders": [],
            "generate_thumbnails": True,
        },
        3: {
            "id": 3,
            "name": "无本地根纯云盘库",
            "kind": "video",
            "root_paths": [],
            "cloud_folders": [{"id": 9, "account_id": 1, "display_path": "/only_cloud"}],
            "generate_thumbnails": True,
        },
        4: {
            "id": 4,
            "name": "未开缩略图警告库",
            "kind": "video",
            "root_paths": [str(local_root)],
            "cloud_folders": [],
            "generate_thumbnails": False,
        },
    }
    items_by_lib = {
        2: [
            {
                "media_item_id": 201,
                "title": "ABP-123.mp4",
                "files": [
                    {
                        "id": 2010,
                        "file_path": str(local_root / "ABP-123.mp4"),
                        "file_name": "ABP-123.mp4",
                        "size_bytes": 1024,
                    }
                ],
            }
        ],
        3: [
            {
                "media_item_id": 301,
                "title": "IPZZ-009.mp4",
                "files": [
                    {
                        "id": 3010,
                        "file_path": "/.movieclaw-cloud/1/only_cloud/IPZZ-009.mp4",
                        "file_name": "IPZZ-009.mp4",
                        "size_bytes": 0,
                        "cloud": {"account_id": 1},
                    }
                ],
            }
        ],
    }

    tracker = {"active": 0, "max_active": 0}
    http_client = httpx.AsyncClient(transport=_build_mock_mt_transport(tracker))
    try:
        storage = SplitKeyStorage(Strict64KStore())
        ops = FakeHostOps(libs, items_by_lib)
        files = FakePluginFiles([local_root], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(
            storage,
            adapter,
            image_cache=PrivateImageCache(files),
            http_client=http_client,
        )
        await engine.update_settings({"metatube_url": "http://mock.metatube.local", "jitter_ms": 0})

        # 1. 本地旧 NFO 复用（无需请求 MetaTube）
        res_local = await engine.sync_and_scrape_library(2)
        assert res_local["stats"]["reused_nfo"] == 1
        assert res_local["stats"]["scraped"] == 0
        assert tracker["max_active"] == 0
        work_abp = await storage.get_work("ABP-123")
        assert work_abp is not None and work_abp["title"] == "ABP-123 旧本地NFO标题"

        # 2. 纯网盘缺本地目录优雅降级（不崩溃、不越权写盘、私密海报墙正常出图）
        res_cloud_no_root = await engine.sync_and_scrape_library(3)
        assert res_cloud_no_root["diagnosis"]["source_mode"] == "cloud_no_root"
        assert res_cloud_no_root["diagnosis"]["health_status"] == "degraded_cloud_no_root"
        assert "空本地目录" in res_cloud_no_root["diagnosis"]["guidance"]
        assert res_cloud_no_root["stats"]["scraped"] == 1
        assert res_cloud_no_root["stats"]["sidecars_written"] == 0
        wall_3 = await engine.get_wall_works(mc_library_id=3, compact=False)
        assert wall_3["total"] == 1
        assert wall_3["works"][0]["has_poster"] is True
        assert wall_3["works"][0]["items"][0]["sidecar_skipped_reason"] == "cloud_no_root"

        # 3. generate_thumbnails=False 诊断警告
        diag_4 = diagnose_library(libs[4])
        assert diag_4.health_status == "warn_thumbnails_off"
        assert any("generate_thumbnails" in w for w in diag_4.warnings)

        # 4. 空列表瞬断保护：不会误清空已有台账
        ops.items_by_lib[3] = []
        res_empty = await engine.sync_and_scrape_library(3)
        assert res_empty["aborted_empty_protection"] is True
        assert (await storage.get_item(3, 301))["status"] == "ready"
    finally:
        await http_client.aclose()


def test_ui_hard_redlines() -> None:
    html_path = Path(__file__).resolve().parent.parent / "web" / "index.html"
    html = html_path.read_text(encoding="utf-8")

    # 1. 零 <dialog> 弹窗
    assert "<dialog" not in html.lower()

    # 2. 零 position: fixed 悬浮条
    assert not re.search(r"position\s*:\s*fixed", html, re.I)

    # 3. 严禁绑定 --mc-accent，必须使用独立亮蓝 --accent: #3b82f6
    assert "--mc-accent" not in html
    assert "--accent: #3b82f6" in html
    assert "background: transparent" in html

    # 4. 所有面向用户的文案写 MovieClaw，不写独立缩写 MC
    visible = re.sub(r"<(style|script)\b[^>]*>[\s\S]*?</\1>", "", html, flags=re.I)
    visible = re.sub(r"<[^>]+>", " ", visible)
    assert not re.search(r"\bMC\b", visible), "界面文案中不允许出现缩写 MC，请统一使用 MovieClaw"
    assert "MovieClaw" in visible

    # 5. 所有跳宿主根路径链接带 target="_top"，且绝不误用 /libraries/ 跳转，且移除插件内建库入口
    assert not re.search(r'href\s*=\s*["\']/libraries/', html, re.I), "用户跳转链接必须用 /library/ 而非 /libraries/"
    assert "去 MovieClaw 媒体库管理创建" not in html
    assert 'href="/library/' in html
    assert '/item/' in html
    assert "createVideoLibrary" not in html
    for m in re.finditer(r"<a\b[^>]*href=[\"'](/[^\"']+)[\"'][^>]*>", html, re.I):
        if not m.group(1).startswith("/api/"):
            assert 'target="_top"' in m.group(0)

    # 6. v0.1.3+ UI 架构红线：移除顶部 toast-bar、独立日志导航页、语义化表格与原生 <details>、设置页表单基线对齐
    assert "toast-bar" not in html
    assert "showToast" not in html
    assert 'id="view-logs"' in html
    assert "日志与记录" in html
    assert 'class="data-table' in html
    assert '<details class="lib-disclosure"' in html
    assert '<label for="cfgToken">Bearer Token</label>' in html
    assert "align-items: end;" in html

    # 7. 性能与隐私视觉红线：零高开销 backdrop-filter、启用无限滚动自动加载与 CSS containment、恢复封面高斯模糊
    assert "backdrop-filter" not in html.lower()
    assert ".wall-blurred" in html
    assert "filter: blur(18px) brightness(0.75)" in html
    assert "wall-masked" not in html
    assert "content-visibility: auto" in html
    assert 'loading="lazy" decoding="async"' in html
    assert "WALL_PAGE_SIZE = 48" in html
    for marker in ("createDocumentFragment()", "new AbortController()", "grid.insertAdjacentHTML('beforeend'",
                   "params.set('include_facets'", "apiFetch('/works/' + encodeURIComponent(workId)",
                   "'/pending' : '/aliases'", "apiFetch('/jobs'", "appState.works_total"):
        assert marker in html
    assert "IntersectionObserver" in html
    assert 'id="wallSentinel"' in html
    assert "420px 0px" in html
    assert "requestAnimationFrame" in html
    assert 'id="wallClearFiltersBtn"' in html
    assert "scrollbar-gutter: stable" in html
    assert "min-width: 108px;" in html
    assert "width: 152px;" in html
    assert "actor-chip" in html
    assert "actor-avatar-wrap" in html
    assert 'id="syncAvatarsBtn"' in html
    assert 'id="avatarSyncHint"' in html
    assert 'id="actorSizeToggleBtn"' in html
    # 确认 syncAvatarsBtn 已归位设置页，不出现在海报墙 actorChipsBar 内避免误触
    actor_bar_match = re.search(r'<div id="actorChipsBar"[\s\S]*?<div id="detailPanel"', html)
    assert actor_bar_match is not None
    assert 'id="actorSizeToggleBtn"' in actor_bar_match.group(0)
    assert 'id="syncAvatarsBtn"' not in actor_bar_match.group(0)
    assert "function closeDetail()" in html
    assert "#detailPanel, .poster-card, .toolbar, .page-head, #wallSentinel" not in html
    assert "t.closest('#detailPanel, .poster-card')" in html
    assert "window.addEventListener('keydown'" in html
    assert "preventScroll: true" in html
    assert 'id="detailPanel" class="detail-panel" tabindex="-1"' in html
    assert ".actor-chips-large" in html
    assert "width: 104px;" in html
    large_css = re.search(r"\.actor-chips-large\s*\{([^}]*)\}", html)
    assert large_css is not None
    assert "flex-wrap: wrap" in large_css.group(1)
    assert "flex-wrap: nowrap" not in large_css.group(1)
    assert "overflow-x: auto" not in large_css.group(1)
    assert "selectedActorObj ? [selectedActorObj]" in html
    assert "mc_mt_actor_avatar_large" in html
    assert 'id="cfgGfriendsUrl"' in html
    assert "data-gfriends-preset=" in html
    assert "<datalist" not in html.lower()
    assert "/actors/sync-status" in html
    assert "startAvatarSyncPolling" in html


@pytest.mark.asyncio
async def test_multi_library_binding_single_pass_state_and_no_create_perm(tmp_path: Path) -> None:
    from mc_metatube_library import build_router

    # 1. 验证已移除 library.create 权限与 create-video 路由
    toml_text = (Path(__file__).resolve().parent.parent / "movieclaw-plugin.toml").read_text(encoding="utf-8")
    assert "library.create" not in toml_text

    root_a = tmp_path / "lib_a"
    root_b = tmp_path / "lib_b"
    root_a.mkdir()
    root_b.mkdir()
    private_dir = tmp_path / "priv_multi"

    libs = {
        11: {"id": 11, "name": "视频库 A", "kind": "video", "root_paths": [str(root_a)], "cloud_folders": [], "generate_thumbnails": True},
        12: {"id": 12, "name": "视频库 B", "kind": "video", "root_paths": [str(root_b)], "cloud_folders": [], "generate_thumbnails": True},
        13: {"id": 13, "name": "未绑定库 C", "kind": "video", "root_paths": [str(root_b)], "cloud_folders": [], "generate_thumbnails": True},
    }
    items_by_lib = {
        11: [{"media_item_id": 1101, "title": "SSIS-011.mp4", "files": [{"id": 1, "file_path": str(root_a / "SSIS-011.mp4"), "file_name": "SSIS-011.mp4", "size_bytes": 100}]}],
        12: [{"media_item_id": 1201, "title": "IPZZ-012.mp4", "files": [{"id": 2, "file_path": str(root_b / "IPZZ-012.mp4"), "file_name": "IPZZ-012.mp4", "size_bytes": 100}]}],
        13: [],
    }

    tracker = {"active": 0, "max_active": 0}
    http_client = httpx.AsyncClient(transport=_build_mock_mt_transport(tracker))
    try:
        raw_store = Strict64KStore()
        storage = SplitKeyStorage(raw_store)
        ops = FakeHostOps(libs, items_by_lib)
        files = FakePluginFiles([root_a, root_b], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(storage, adapter, image_cache=PrivateImageCache(files), http_client=http_client)

        router = build_router(engine)
        route_paths = {getattr(r, "path", "") for r in router.routes}
        assert "/libraries/create-video" not in route_paths
        assert "/libraries/sync-all" in route_paths
        assert "/logs" in route_paths

        await engine.update_settings({"metatube_url": "http://mock.metatube.local", "jitter_ms": 0})
        await engine.bind_library({"mc_library_id": 11})
        await engine.bind_library({"mc_library_id": 12})

        sync_all_res = await engine.sync_all_bound_libraries(async_job=False)
        assert sync_all_res["total_libraries"] == 2
        assert len(sync_all_res["triggered"]) == 2
        assert not sync_all_res["errors"]

        # 统计 get_full_state() 中 storage.list_items 的调用次数：每个绑定库必须仅读 1 次！
        call_counts: Dict[int, int] = {}
        orig_list_items = storage.list_items

        async def counting_list_items(lid: int):
            call_counts[lid] = call_counts.get(lid, 0) + 1
            return await orig_list_items(lid)

        storage.list_items = counting_list_items  # type: ignore[method-assign]
        state = await engine.get_full_state()
        assert call_counts == {11: 1, 12: 1}, f"get_full_state 存在重复读取: {call_counts}"
        assert len(state["works"]) == 2
        assert sum(1 for l in state["libraries"] if l["bound"]) == 2
        assert sum(1 for l in state["libraries"] if not l["bound"]) == 1
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_manual_rescrape_ambiguous_crop_and_missing_streak(tmp_path: Path) -> None:
    local_root = tmp_path / "lib5"
    local_root.mkdir()
    private_dir = tmp_path / "priv5"

    libs = {
        5: {
            "id": 5,
            "name": "测试混合库",
            "kind": "video",
            "root_paths": [str(local_root)],
            "cloud_folders": [],
            "generate_thumbnails": True,
        }
    }
    items = [
        {
            "media_item_id": 501,
            "title": "无番号散片.mp4",
            "files": [{"id": 5010, "file_path": str(local_root / "无番号散片.mp4"), "file_name": "无番号散片.mp4", "size_bytes": 100}],
        },
        {
            "media_item_id": 502,
            "title": "AMBIG-001.mp4",
            "files": [{"id": 5020, "file_path": str(local_root / "AMBIG-001.mp4"), "file_name": "AMBIG-001.mp4", "size_bytes": 100}],
        },
        {
            "media_item_id": 503,
            "title": "MISS-404.mp4",
            "files": [{"id": 5030, "file_path": str(local_root / "MISS-404.mp4"), "file_name": "MISS-404.mp4", "size_bytes": 100}],
        },
    ]

    tracker = {"active": 0, "max_active": 0}
    http_client = httpx.AsyncClient(transport=_build_mock_mt_transport(tracker))
    try:
        storage = SplitKeyStorage(Strict64KStore())
        ops = FakeHostOps(libs, {5: items})
        files = FakePluginFiles([local_root], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(
            storage,
            adapter,
            image_cache=PrivateImageCache(files),
            http_client=http_client,
        )
        await engine.update_settings({"metatube_url": "http://mock.metatube.local", "jitter_ms": 0})
        res = await engine.sync_and_scrape_library(5)
        assert res["stats"]["needs_manual"] == 1
        assert res["stats"]["ambiguous"] == 1
        assert res["stats"]["failed"] == 1

        pending = await engine.get_pending_queue(5)
        assert len(pending) == 3

        # 1. 手工补番号重刮
        r1 = await engine.rescrape_item(5, 501, manual_code="ssis-888")
        assert r1["outcome"]["kind"] == "ready"
        assert (local_root / "无番号散片.nfo").is_file()

        # 2. 歧义项选定候选
        r2 = await engine.rescrape_item(5, 502, provider="FANZA", movie_id="AMBIG-001A")
        assert r2["outcome"]["kind"] == "ready"

        # 3. 切换裁切模式（递增版本号并重写旁车）
        updated = await engine.update_work("SSIS-888", {"crop_mode": "center"})
        assert updated["crop_mode"] == "center"
        assert updated["image_version"] == 2

        # 4. 连续 3 次消失才标 missing
        ops.items_by_lib[5] = [items[0], items[1]]  # 移除 503
        await engine.sync_and_scrape_library(5)
        assert (await storage.get_item(5, 503))["status"] != "missing"
        await engine.sync_and_scrape_library(5)
        assert (await storage.get_item(5, 503))["status"] != "missing"
        await engine.sync_and_scrape_library(5)
        assert (await storage.get_item(5, 503))["status"] == "missing"
    finally:
        await http_client.aclose()


class FakeJobsClient:
    """模拟 MovieClaw plugin-jobs 客户端，用于验证事件防抖自动入队。"""

    def __init__(self) -> None:
        self.created: List[Dict[str, Any]] = []

    async def create(
        self,
        job_type: str,
        *,
        input: Dict[str, Any] | None = None,
        subject: str = "",
        dedupe_key: str = "",
    ) -> Any:
        job_id = f"job-{len(self.created) + 1}"
        self.created.append(
            {
                "id": job_id,
                "job_type": job_type,
                "input": input or {},
                "subject": subject,
                "dedupe_key": dedupe_key,
            }
        )
        return type("FakeJobRef", (), {"id": job_id})()


@pytest.mark.asyncio
async def test_library_files_added_auto_scrape_debounce_and_defaults(tmp_path: Path) -> None:
    from mc_metatube_library.pipeline import JOB_TYPE_SYNC, LibraryBindingConfig

    # 1. 验证默认开启自动刮削与定时巡检、零新增权限且订阅了 library.files.added
    assert LibraryBindingConfig(mc_library_id=1).auto_scan_enabled is True
    init_src = (Path(__file__).resolve().parent.parent / "mc_metatube_library" / "__init__.py").read_text(encoding="utf-8")
    assert "default_enabled=True" in init_src
    assert "LIBRARY_FILES_ADDED" in init_src
    assert 'id="files-added"' in init_src

    toml_src = (Path(__file__).resolve().parent.parent / "movieclaw-plugin.toml").read_text(encoding="utf-8")
    assert '"library.files.added" = "^2.0"' in toml_src
    assert "library.create" not in toml_src

    # 2. 验证事件防抖合并与按库策略过滤
    root_1 = tmp_path / "auto_on"
    root_2 = tmp_path / "auto_off"
    root_1.mkdir()
    root_2.mkdir()
    private_dir = tmp_path / "priv_evt"

    libs = {
        1: {"id": 1, "name": "自动刮削库", "kind": "video", "root_paths": [str(root_1)], "cloud_folders": [], "generate_thumbnails": True},
        2: {"id": 2, "name": "手动刮削库", "kind": "video", "root_paths": [str(root_2)], "cloud_folders": [], "generate_thumbnails": True},
    }
    storage = SplitKeyStorage(Strict64KStore())
    ops = FakeHostOps(libs, {1: [], 2: []})
    files = FakePluginFiles([root_1, root_2], private_dir)
    adapter = MovieClawAdapter(ops, files)
    fake_jobs = FakeJobsClient()
    engine = MetaTubeEngine(storage, adapter, image_cache=PrivateImageCache(files), jobs_client=fake_jobs)
    try:
        # 绑定库 1（默认开启自动刮削）与库 2（关闭自动刮削）
        await engine.bind_library({"mc_library_id": 1})
        await engine.bind_library({"mc_library_id": 2, "auto_scan_enabled": False})

        # 未绑定库 99：跳过
        evt_unbound = type("Evt", (), {"library_id": 99, "files": ("a.mp4",)})()
        assert await engine.on_library_files_added(evt_unbound, debounce_seconds=0.04) is False

        # 关闭自动刮削的库 2：跳过
        evt_off = type("Evt", (), {"library_id": 2, "files": ("b.mp4",)})()
        assert await engine.on_library_files_added(evt_off, debounce_seconds=0.04) is False

        # 开启自动刮削的库 1：连续两次入库事件在防抖窗口内合并为 1 次后台增量刮削
        evt_on_1 = type("Evt", (), {"library_id": 1, "files": ("SSIS-001.mp4", "SSIS-002.mp4")})()
        evt_on_2 = type("Evt", (), {"library_id": 1, "files": ("SSIS-003.mp4",)})()
        assert await engine.on_library_files_added(evt_on_1, debounce_seconds=0.05) is True
        await asyncio.sleep(0.015)
        assert await engine.on_library_files_added(evt_on_2, debounce_seconds=0.05) is True

        # 防抖窗口未到前不应触发
        assert len(fake_jobs.created) == 0
        await asyncio.sleep(0.09)

        # 窗口结束后仅触发 1 次增量任务
        assert len(fake_jobs.created) == 1
        assert fake_jobs.created[0]["job_type"] == JOB_TYPE_SYNC
        assert fake_jobs.created[0]["input"]["mc_library_id"] == 1
        assert fake_jobs.created[0]["input"]["force"] is False

        logs = await storage.get_logs()
        assert any("新入账 3 个文件" in (entry.get("message") or "") for entry in logs)
    finally:
        await engine.close()


class FakeJobContext:
    """模拟 MovieClaw 后台任务上下文，记录所有进度回报并支持按条件触发取消。"""

    def __init__(self, *, cancel_check: Any = None) -> None:
        self.job_id = "job-test-large"
        self.progress_events: List[Dict[str, Any]] = []
        self._cancel_check = cancel_check

    async def update_progress(self, **kwargs: Any) -> None:
        self.progress_events.append(dict(kwargs))

    async def cancel_requested(self) -> bool:
        if callable(self._cancel_check):
            return bool(self._cancel_check())
        return False


def _build_fast_mock_mt_transport() -> httpx.MockTransport:
    """零人工延迟的 MetaTube Mock，用于 500 条大库性能压测。"""
    sample_jpeg = _make_jpeg_bytes(400, 268)

    async def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/movies/search":
            q = (request.url.params.get("q") or "").upper()
            return httpx.Response(
                200,
                json={"data": [{"id": q, "number": q, "title": f"{q} 标题", "provider": "FANZA"}]},
            )
        if path.startswith("/v1/movies/FANZA/"):
            code = path.split("/")[-1]
            return httpx.Response(
                200,
                json={
                    "data": {
                        "id": code,
                        "number": code,
                        "title": f"{code} 大库压测片名",
                        "summary": f"{code} 剧情简介",
                        "provider": "FANZA",
                        "score": 4.5,
                        "runtime": 120,
                        "maker": "S1",
                        "series": "压测系列",
                        "actors": ["河北彩花"],
                        "genres": ["单体作品"],
                        "release_date": "2024-08-01T00:00:00Z",
                        "cover_url": f"http://mock.metatube.local/img/{code}.jpg",
                        "thumb_url": f"http://mock.metatube.local/img/{code}.jpg",
                    }
                },
            )
        if path.startswith("/v1/images/") or path.startswith("/img/"):
            return httpx.Response(200, content=sample_jpeg, headers={"content-type": "image/jpeg"})
        return httpx.Response(404, json={"error": "not found"})

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_large_library_500_streaming_incremental_and_per_item_refresh(tmp_path: Path) -> None:
    """500 条大库压测：不前置全量拉详情、已刮削零 IPC 跳过、仅精准逐条刷新新写旁车的影片（0 次整库重刷）、determinate 进度递增。"""
    root_dir = tmp_path / "big_lib_19"
    root_dir.mkdir()
    private_dir = tmp_path / "priv_big"

    items = []
    for i in range(1, 501):
        code = f"SSIS-{i:03d}"
        vpath = str(root_dir / ".movieclaw-cloud" / "1" / "jp" / f"{code}.mp4")
        items.append(
            {
                "media_item_id": i,
                "title": f"{code}.mp4",
                "files": [
                    {
                        "id": 10000 + i,
                        "file_path": vpath,
                        "file_name": f"{code}.mp4",
                        "size_bytes": 0,
                        "cloud": {"account_id": 1, "remote_id": f"r{i}"},
                    }
                ],
            }
        )

    libs = {
        19: {
            "id": 19,
            "name": "日本有码",
            "kind": "video",
            "root_paths": [str(root_dir)],
            "cloud_folders": [{"id": 1, "account_id": 1, "display_path": "/jp"}],
            "generate_thumbnails": True,
        }
    }

    http_client = httpx.AsyncClient(transport=_build_fast_mock_mt_transport())
    try:
        raw_store = Strict64KStore()
        storage = SplitKeyStorage(raw_store)
        ops = FakeHostOps(libs, {19: items})
        files = FakePluginFiles([root_dir], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(storage, adapter, image_cache=PrivateImageCache(files), http_client=http_client)
        await engine.update_settings({"metatube_url": "http://mock.metatube.local", "concurrency": 4, "jitter_ms": 0})
        await engine.bind_library({"mc_library_id": 19})

        # 预置前 480 条为已刮削且已写旁车，仅留最后 20 条（481..500）为待刮新片
        pre_items = []
        for i in range(1, 481):
            code = f"SSIS-{i:03d}"
            await storage.save_work(code, {"work_id": code, "code": code, "title": f"{code} 已刮", "meta_source": "metatube"})
            pre_items.append(
                {
                    "mc_library_id": 19,
                    "mc_item_id": i,
                    "filename": f"{code}.mp4",
                    "file_path": str(root_dir / ".movieclaw-cloud" / "1" / "jp" / f"{code}.mp4"),
                    "norm_code": code,
                    "work_id": code,
                    "status": "ready",
                    "sidecar_written": True,
                    "missing_streak": 0,
                }
            )
        await storage.save_items_batch(19, pre_items)

        ctx = FakeJobContext()
        res = await engine.sync_and_scrape_library(19, job_ctx=ctx)

        # 1. 绝不前置拉取 500 条详情：仅按需拉取 20 条新片（<= 23）
        assert len(ops.get_item_calls) <= 23, f"get_library_item 调用过多: {len(ops.get_item_calls)}"
        assert res["stats"]["total"] == 500
        assert res["stats"]["skipped"] == 480
        assert res["stats"]["scraped"] == 20
        assert res["stats"]["sidecars_written"] == 20
        assert res["stats"]["native_refreshed"] == 20

        # 2. 仅精准调用 20 次单条 refresh_item_metadata（仅针对 481..500），绝不触发整库 refresh_library_metadata
        assert sorted(ops.refreshed_items) == [(19, i) for i in range(481, 501)]
        assert ops.refreshed_libs == []

        # 3. 进度回报包含翻页清单提示 + determinate 递增 current/total
        page_msgs = [e["message"] for e in ctx.progress_events if e.get("mode") == "indeterminate" and "已读取" in e.get("message", "")]
        assert len(page_msgs) >= 3  # 500 条按 200/页至少 3 页
        det_events = [e for e in ctx.progress_events if e.get("mode") == "determinate"]
        assert len(det_events) >= 2
        currents = [int(e["current"]) for e in det_events]
        assert currents == sorted(currents)
        assert currents[0] == 0
        assert currents[-1] == 20
        assert all(int(e["total"]) == 20 for e in det_events)

        # 4. 模拟再新增 3 部：仅拉 3 次详情并精准刷新这 3 部（0 次整库刷新）
        ops.get_item_calls.clear()
        ops.refreshed_items.clear()
        for i in range(501, 504):
            code = f"IPZZ-{i:03d}"
            items.append(
                {
                    "media_item_id": i,
                    "title": f"{code}.mp4",
                    "files": [
                        {
                            "id": 10000 + i,
                            "file_path": str(root_dir / ".movieclaw-cloud" / "1" / "jp" / f"{code}.mp4"),
                            "file_name": f"{code}.mp4",
                            "size_bytes": 0,
                            "cloud": {"account_id": 1, "remote_id": f"r{i}"},
                        }
                    ],
                }
            )
        res_small = await engine.sync_and_scrape_library(19, job_ctx=FakeJobContext())
        assert len(ops.get_item_calls) == 3
        assert res_small["stats"]["skipped"] == 500
        assert res_small["stats"]["scraped"] == 3
        assert sorted(ops.refreshed_items) == [(19, 501), (19, 502), (19, 503)]
        assert ops.refreshed_libs == []
        assert raw_store.max_written_bytes < 48 * 1024
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_large_library_cancel_checkpoint_and_resume(tmp_path: Path) -> None:
    """中途取消任务时，已完成条目立即持久化；二次启动自动跳过已完成项实现断点续刮，且首次不前置拉满 30 条详情。"""
    root_dir = tmp_path / "cancel_lib"
    root_dir.mkdir()
    private_dir = tmp_path / "priv_cancel"

    items = [
        {
            "media_item_id": i,
            "title": f"ABP-{i:03d}.mp4",
            "files": [{"id": 2000 + i, "file_path": str(root_dir / f"ABP-{i:03d}.mp4"), "file_name": f"ABP-{i:03d}.mp4", "size_bytes": 100}],
        }
        for i in range(1, 31)
    ]
    libs = {
        20: {
            "id": 20,
            "name": "断点续刮测试库",
            "kind": "video",
            "root_paths": [str(root_dir)],
            "cloud_folders": [],
            "generate_thumbnails": True,
        }
    }

    http_client = httpx.AsyncClient(transport=_build_fast_mock_mt_transport())
    try:
        storage = SplitKeyStorage(Strict64KStore())
        ops = FakeHostOps(libs, {20: items})
        files = FakePluginFiles([root_dir], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(storage, adapter, image_cache=PrivateImageCache(files), http_client=http_client)
        await engine.update_settings({"metatube_url": "http://mock.metatube.local", "concurrency": 2, "jitter_ms": 0})
        await engine.bind_library({"mc_library_id": 20})

        # 拉取 12 条详情后触发取消
        ctx_cancel = FakeJobContext(cancel_check=lambda: len(ops.get_item_calls) >= 12)
        res1 = await engine.sync_and_scrape_library(20, job_ctx=ctx_cancel)

        assert res1["status"] == "cancelled"
        first_scraped = res1["stats"]["scraped"]
        assert 1 <= first_scraped < 30
        # 证明未前置拉满全部 30 条详情
        assert len(ops.get_item_calls) < 20

        saved_after_cancel = await storage.list_items(20)
        ready_after_cancel = [it for it in saved_after_cancel.values() if it.get("status") == "ready"]
        assert len(ready_after_cancel) == first_scraped

        # 二次运行断点续刮：跳过已完成的 first_scraped 条，补完剩余条目
        ops.get_item_calls.clear()
        res2 = await engine.sync_and_scrape_library(20, job_ctx=FakeJobContext())
        assert res2["status"] == "completed"
        assert res2["stats"]["skipped"] == first_scraped
        assert res2["stats"]["scraped"] == 30 - first_scraped
        assert len(ops.get_item_calls) == 30 - first_scraped

        final_saved = await storage.list_items(20)
        assert sum(1 for it in final_saved.values() if it.get("status") == "ready") == 30
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_concurrent_shard_writes_zero_data_loss() -> None:
    """并发多 Worker 同时写同一分片与同一日志键时，由 asyncio.Lock 严格串行化，0 丢数据。"""

    class YieldingStore(Strict64KStore):
        async def get(self, key: str, *, scope: str = "global", default: Any = None) -> Any:
            await asyncio.sleep(0.002)
            return await super().get(key, scope=scope, default=default)

        async def set(self, key: str, value: Any, *, scope: str = "global", secret: bool = False) -> None:
            await asyncio.sleep(0.002)
            await super().set(key, value, scope=scope, secret=secret)

    raw_store = YieldingStore()
    storage = SplitKeyStorage(raw_store)

    # 1..24 全部落在同一分片 ishard_0000 中，同时并发写盘
    await asyncio.gather(
        *(
            storage.save_item(
                99,
                i,
                {
                    "mc_item_id": i,
                    "filename": f"RACE-{i:03d}.mp4",
                    "file_path": f"/data/RACE-{i:03d}.mp4",
                    "status": "ready",
                },
            )
            for i in range(1, 25)
        )
    )
    loaded = await storage.list_items(99)
    assert len(loaded) == 24
    assert sorted(loaded.keys()) == list(range(1, 25))

    # 20 个并发 append_log 写入同一 run_logs_v1 键，0 丢失
    await asyncio.gather(*(storage.append_log("info", f"并发日志-{i:02d}", library_id=99) for i in range(20)))
    logs = await storage.get_logs()
    msgs = {l["message"] for l in logs}
    assert len(msgs) == 20
    assert all(f"并发日志-{i:02d}" in msgs for i in range(20))


@pytest.mark.asyncio
async def test_library_diagnosis_uses_real_movieclaw_item_count(tmp_path: Path) -> None:
    """台账仅落盘 10 条而 MovieClaw 媒体库 stats.item_count=1944 时，stats.total 必须为 1944（10 / 1944）。"""
    root_dir = tmp_path / "lib19_diag"
    root_dir.mkdir()
    private_dir = tmp_path / "priv_diag"

    libs = {
        19: {
            "id": 19,
            "name": "日本有码",
            "kind": "video",
            "root_paths": [str(root_dir)],
            "cloud_folders": [{"id": 1, "account_id": 1, "display_path": "/jp"}],
            "generate_thumbnails": True,
            "stats": {"item_count": 1944},
        }
    }
    storage = SplitKeyStorage(Strict64KStore())
    ops = FakeHostOps(libs, {19: []})
    files = FakePluginFiles([root_dir], private_dir)
    adapter = MovieClawAdapter(ops, files)
    engine = MetaTubeEngine(storage, adapter, image_cache=PrivateImageCache(files))

    await engine.bind_library({"mc_library_id": 19})
    await storage.save_items_batch(
        19,
        [
            {
                "mc_library_id": 19,
                "mc_item_id": i,
                "filename": f"SSIS-{i:03d}.mp4",
                "file_path": str(root_dir / ".movieclaw-cloud" / "1" / "jp" / f"SSIS-{i:03d}.mp4"),
                "status": "ready",
                "sidecar_written": True,
            }
            for i in range(1, 11)
        ],
    )

    diagnosed = await engine.list_libraries_with_diagnosis()
    assert len(diagnosed) == 1
    st = diagnosed[0]["stats"]
    assert st["ready"] == 10
    assert st["tracked"] == 10
    assert st["library_total"] == 1944
    assert st["total"] == 1944


@pytest.mark.asyncio
async def test_dual_source_actor_avatars_gfriends_metatube_nfo_and_cooldown(tmp_path: Path) -> None:
    """双源演员头像引擎测试：Gfriends 优先（AI-Fix + 别名 + 重复符 + 304 gzip IPC 缓存）+ MetaTube 互补 + NFO <thumb> + 7天冷却。"""
    from mc_metatube_library import build_router
    from mc_metatube_library.gfriends import GfriendsIndex, normalize_actor_name
    from mc_metatube_library.images import actor_avatar_key, crop_avatar_jpeg

    # 1. 验证日文重复符展开与 AI-Fix 优先匹配
    assert normalize_actor_name("佐々波綾") == normalize_actor_name("佐佐波綾")
    idx = GfriendsIndex.from_filetree(
        {
            "Content": {
                "S1": {
                    "三上悠亜（鬼頭桃菜）.jpg": "AI-Fix-三上悠亜.jpg?t=1",
                    "佐々波綾.jpg": "佐々波綾.jpg",
                },
                "Old": {
                    "三上悠亜.jpg": "三上悠亜.jpg",
                },
            }
        },
        "https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/",
    )
    hit_url = idx.lookup(["鬼頭桃菜"])
    assert hit_url is not None and "AI-Fix-" in hit_url
    assert idx.lookup(["佐佐波綾"]) is not None

    # 2. 验证 Pillow 居上 1:1 高清头像裁切（默认 240x240）
    tall_img = _make_jpeg_bytes(300, 500, color=(200, 80, 90))
    avatar_jpg = crop_avatar_jpeg(tall_img)
    assert avatar_jpg is not None
    with Image.open(io.BytesIO(avatar_jpg)) as im:
        assert im.size == (240, 240)

    # 3. 端到端双源抓取（Gfriends 命中三上悠亚、MetaTube 命中河北彩伽、未知演员冷却去重）
    root_dir = tmp_path / "avatar_lib"
    root_dir.mkdir()
    private_dir = tmp_path / "avatar_priv"
    avatar_sample = _make_jpeg_bytes(240, 320, color=(60, 140, 240))
    poster_sample = _make_jpeg_bytes(800, 538, color=(40, 110, 220))
    call_log = {"gfriends_tree": 0, "mt_actor_search": []}

    async def dual_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        path = request.url.path
        if url_str.endswith("/Filetree.json"):
            call_log["gfriends_tree"] += 1
            if request.headers.get("if-none-match") == '"etag-gf-1"':
                return httpx.Response(304, headers={"etag": '"etag-gf-1"'})
            return httpx.Response(
                200,
                headers={"etag": '"etag-gf-1"'},
                json={
                    "Content": {
                        "S1": {
                            "三上悠亜（鬼頭桃菜）.jpg": "AI-Fix-Mikami.jpg",
                        }
                    }
                },
            )
        if "/Content/S1/AI-Fix-Mikami.jpg" in path:
            return httpx.Response(200, content=avatar_sample, headers={"content-type": "image/jpeg"})
        if path == "/v1/movies/search":
            return httpx.Response(
                200,
                json={"data": [{"id": "SSIS-777", "number": "SSIS-777", "title": "SSIS-777 标题", "provider": "FANZA"}]},
            )
        if path == "/v1/movies/FANZA/SSIS-777":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "id": "SSIS-777",
                        "number": "SSIS-777",
                        "title": "SSIS-777 双源头像实测",
                        "provider": "FANZA",
                        "actors": ["鬼頭桃菜", "河北彩花", "不存在的神秘演员"],
                        "cover_url": "http://mock.metatube.local/img/SSIS-777.jpg",
                    }
                },
            )
        if path == "/v1/actors/search":
            q = request.url.params.get("q") or ""
            call_log["mt_actor_search"].append(q)
            if "河北" in q:
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "id": "act-kawakita",
                                "name": "河北彩花",
                                "provider": "GFRIENDS",
                                "images": ["http://mock.metatube.local/img/actor-kawakita.jpg"],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={"data": []})
        if path.startswith("/img/actor-"):
            return httpx.Response(200, content=avatar_sample, headers={"content-type": "image/jpeg"})
        if path.startswith("/img/") or path.startswith("/v1/images/"):
            return httpx.Response(200, content=poster_sample, headers={"content-type": "image/jpeg"})
        return httpx.Response(404)

    libs = {
        30: {
            "id": 30,
            "name": "头像实测库",
            "kind": "video",
            "root_paths": [str(root_dir)],
            "cloud_folders": [],
            "generate_thumbnails": True,
            "stats": {"item_count": 1},
        }
    }
    items = [
        {
            "media_item_id": 3001,
            "title": "SSIS-777.mp4",
            "files": [{"id": 30010, "file_path": str(root_dir / "SSIS-777.mp4"), "file_name": "SSIS-777.mp4", "size_bytes": 100}],
        }
    ]

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(dual_handler))
    try:
        storage = SplitKeyStorage(Strict64KStore())
        ops = FakeHostOps(libs, {30: items})
        files = FakePluginFiles([root_dir], private_dir)
        adapter = MovieClawAdapter(ops, files)
        engine = MetaTubeEngine(storage, adapter, image_cache=PrivateImageCache(files), http_client=http_client)
        await engine.update_settings(
            {
                "metatube_url": "http://mock.metatube.local",
                "gfriends_enabled": True,
                "gfriends_base_url": "https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/",
                "jitter_ms": 0,
            }
        )
        await engine.bind_library({"mc_library_id": 30})
        await engine.sync_and_scrape_library(30)

        # Gfriends 索引仅拉 1 次并落盘 gzip 缓存（经 PLUGIN_FILES）
        assert call_log["gfriends_tree"] == 1
        assert (private_dir / "filetree.json.gz").is_file()

        # 三上悠亚（Gfriends）与河北彩伽（MetaTube 互补）头像均缓存为 160x160 JPEG
        key_mikami = actor_avatar_key("三上悠亚")
        key_kawakita = actor_avatar_key("河北彩伽")
        key_miss = actor_avatar_key("不存在的神秘演员")
        assert await engine.image_cache.read_avatar(key_mikami) is not None
        assert await engine.image_cache.read_avatar(key_kawakita) is not None
        assert await engine.image_cache.read_avatar(key_miss) is None

        # 验证 NFO 中自动写入了 <thumb>（点亮 MovieClaw 原生库演职员头像）
        nfo_text = (root_dir / "SSIS-777.nfo").read_text(encoding="utf-8")
        assert "<thumb>https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/Content/S1/AI-Fix-Mikami.jpg</thumb>" in nfo_text

        # 验证 get_wall_works 返回带 avatar_url 的 facets.actors 与 works[].actors
        wall = await engine.get_wall_works(mc_library_id=30)
        actor_facets = {a["name"]: a for a in wall["facets"]["actors"]}
        assert actor_facets["三上悠亚"]["avatar_url"] == f"/api/v1/plugins/mc-metatube-library/actors/{key_mikami}/avatar"
        assert actor_facets["河北彩伽"]["avatar_url"] == f"/api/v1/plugins/mc-metatube-library/actors/{key_kawakita}/avatar"
        assert actor_facets["不存在的神秘演员"]["avatar_url"] is None

        # 验证未命中演员 7 天冷却生效（二次调用不再打 MetaTube）
        before_miss_calls = len(call_log["mt_actor_search"])
        res_cd = await engine.ensure_actor_avatar("不存在的神秘演员")
        assert res_cd["ok"] is False and res_cd["source"] == "cooldown"
        assert len(call_log["mt_actor_search"]) == before_miss_calls

        # 验证路由已注册 /actors/{actor_key}/avatar、/actors/sync-avatars 与 /actors/sync-status
        router = build_router(engine)
        route_paths = {getattr(r, "path", "") for r in router.routes}
        assert "/actors/{actor_key}/avatar" in route_paths
        assert "/actors/sync-avatars" in route_paths
        assert "/actors/sync-status" in route_paths

        # 验证异步补拉任务：毫秒返回 + 防重复并发 + 完整状态流转至 done
        await storage.save_work(
            "SSIS-778",
            {"work_id": "SSIS-778", "code": "SSIS-778", "title": "测试", "actors": [{"name": "鬼頭桃菜"}]},
        )
        start_res = await engine.start_sync_actor_avatars(force=True, update_nfo=False, async_run=True)
        assert start_res["started"] is True
        assert start_res["status"]["running"] is True
        # 立即再次调用触发防重复并发保护
        dup_res = await engine.start_sync_actor_avatars(force=True, update_nfo=False, async_run=True)
        assert dup_res["already_running"] is True
        # 等待后台任务完成
        assert engine._avatar_sync_task is not None
        await engine._avatar_sync_task
        final_st = engine.get_avatar_sync_status()
        assert final_st["running"] is False
        assert final_st["phase"] == "done"
        assert final_st["fetched"] >= 1
        assert final_st["finished_at"] > 0

        # 验证 ETag 304 复用路径
        engine.gfriends._loaded_at = 0.0
        await storage.save_gfriends_meta(
            {
                "base_url": "https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/",
                "etag": '"etag-gf-1"',
                "fetched_at": 1,
                "entry_count": 1,
            }
        )
        idx_304 = await engine.gfriends.get_index("https://cdn.jsdelivr.net/gh/gfriends/gfriends@master/")
        assert idx_304 is not None and idx_304.lookup(["鬼頭桃菜"]) is not None
    finally:
        await http_client.aclose()

