"""Unit & mocked end-to-end tests for sub-115 MovieClaw plugin (pure 115 Cookie)."""

from __future__ import annotations

import asyncio
import json
import struct
import sys
import unittest
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient

PLUGIN_DIR = Path(__file__).resolve().parent.parent
REF_DIR = PLUGIN_DIR.parent / "ref"
sys.path.insert(0, str(PLUGIN_DIR))
if REF_DIR.is_dir():
    sys.path.insert(0, str(REF_DIR))

import client_115 as c115  # noqa: E402
import sub_115 as plugin_mod  # noqa: E402
import sources  # noqa: E402


class FakeStore:
    MAX_VALUE_BYTES = 64 * 1024

    def __init__(self) -> None:
        self.data: dict[str, Any] = {}

    async def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    async def set(self, key: str, value: Any, *, secret: bool = False) -> None:
        encoded = json.dumps(value, ensure_ascii=False).encode("utf-8")
        if len(encoded) > self.MAX_VALUE_BYTES:
            raise ValueError(f"PLUGIN_DATA key {key!r} exceeded 64KB limit ({len(encoded)} bytes)")
        self.data[key] = value

    async def delete(self, key: str) -> None:
        self.data.pop(key, None)


class FakeOps:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def call(self, op_id: str, payload: dict[str, Any]) -> Any:
        self.calls.append((op_id, payload))
        if op_id == "library.list":
            return {
                "items": [
                    {
                        "id": 2,
                        "name": "115 剧集库",
                        "kind": "tv",
                        "cloud_folders": [{"display_path": "/媒体库/剧集"}],
                    },
                    {
                        "id": 1,
                        "name": "115 电影库",
                        "kind": "movie",
                        "cloud_folders": [{"display_path": "/媒体库/电影"}],
                    },
                ]
            }
        if op_id == "search.titles":
            return {
                "titles": [
                    {
                        "id": 99999,
                        "tmdb_id": 99999,
                        "title": "庆余年",
                        "year": 2024,
                        "media_type": "tv",
                        "poster_url": "https://image.tmdb.org/t/p/w342/demo.jpg",
                    }
                ]
            }
        if op_id == "library.scan.start":
            return {"ok": True}
        return {}


class Fake115Client:
    """In-memory mock of Client115 recording all 115 operations."""

    def __init__(
        self,
        staged_files: list[c115.CloudFile] | None = None,
        cloud_files: list[c115.CloudFile] | None = None,
    ) -> None:
        self.staged_files = staged_files or []
        self.cloud_files = cloud_files or []
        self.created_folders: list[str] = []
        self.added_shares: list[tuple[str, str, str]] = []
        self.added_offlines: list[tuple[str, str]] = []
        self.renames: list[tuple[str, str]] = []
        self.moves: list[tuple[list[str], str, int]] = []
        self.deleted_staging: list[str] = []
        self.deleted_replaced: list[str] = []
        self.op_order: list[str] = []
        self.closed = False

    async def close(self) -> None:
        self.closed = True

    async def check_cookie(self, *, raise_on_expired: bool = False) -> c115.Account115Info:
        if getattr(self, "cookie_expired", False):
            if raise_on_expired:
                raise c115.CookieExpiredError("115 Cookie 已失效 (errno=99)")
            return c115.Account115Info(valid=False, error="115 Cookie 已失效 (errno=99)")
        return c115.Account115Info(valid=True, user_id="123456", user_name="nas_user")

    async def find_file_by_path(self, path: str, *, use_cache: bool = True) -> c115.CloudFile | None:
        if "_mc_staging" in path:
            return c115.CloudFile(id="dir1", name="_mc_staging", full_path=path, is_directory=True)
        if self.cloud_files:
            return c115.CloudFile(id="dir_cloud", name="entry", full_path=path, is_directory=True)
        return None

    async def ensure_folder(self, path: str) -> str:
        self.created_folders.append(path)
        return path

    async def add_shared_link(self, shared_url: str, to_folder: str, password: str = "") -> None:
        self.added_shares.append((shared_url, to_folder, password))

    async def add_offline_files(self, urls: str, to_folder: str) -> c115.CloudOpResult:
        self.added_offlines.append((urls, to_folder))
        return c115.CloudOpResult(success=True)

    async def walk_files(self, root_path: str, *, max_depth: int = 5) -> list[c115.CloudFile]:
        src = self.staged_files if "_mc_staging" in root_path else self.cloud_files
        return [
            c115.CloudFile(
                id=f.id,
                name=f.name,
                full_path=f.full_path if f.full_path and f.full_path.startswith("/") else f"{root_path}/{f.name}",
                size=f.size,
                is_directory=f.is_directory,
            )
            for f in src
        ]

    async def rename_files(self, renames: list[tuple[str, str]]) -> c115.CloudOpResult:
        self.renames.extend(renames)
        return c115.CloudOpResult(success=True)

    async def move_files(
        self,
        file_paths: list[str],
        dest_path: str,
        *,
        conflict_policy: int = c115.CONFLICT_SKIP,
        src_names: list[str] | None = None,
    ) -> c115.CloudOpResult:
        self.moves.append((list(file_paths), dest_path, conflict_policy))
        self.op_order.append(f"move:{dest_path}")
        return c115.CloudOpResult(success=True)

    async def safe_delete_staging(self, target_path: str, staging_root: str) -> c115.CloudOpResult:
        safe = c115.validate_safe_delete_path(target_path, staging_root)
        self.deleted_staging.append(safe)
        return c115.CloudOpResult(success=True)

    async def delete_replaced_file(self, file_path: str, allowed_entry_dir: str, *, file_id: str = "") -> c115.CloudOpResult:
        safe = c115.validate_safe_replace_file_path(file_path, allowed_entry_dir)
        self.deleted_replaced.append(safe)
        self.op_order.append(f"delete_replaced:{safe}")
        return c115.CloudOpResult(success=True)


class TestSourcesAndParser(unittest.TestCase):
    def test_tg_channel_html_parser(self) -> None:
        sample_html = """
        <div data-post="NewQuark115/1024">
          <div class="tgme_widget_message_text">庆余年 第二季 更新至16集<br/>
          链接：https://115cdn.com/s/sw3ab89cd12 提取码：x9k2</div>
        </div>
        <div data-post="NewQuark115/1025">
          <div class="tgme_widget_message_text">钢铁侠 4K Remux<br/>
          magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567</div>
        </div>
        """
        cands, max_id = sources.parse_tg_channel_html(sample_html, "NewQuark115", keyword="庆余年")
        self.assertEqual(max_id, 1025)
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0].link_type, "115")
        self.assertEqual(cands[0].password, "x9k2")
        self.assertIn("sw3ab89cd12", cands[0].url)

    def test_episode_parsing_and_filtering(self) -> None:
        self.assertEqual(sources.parse_season_episode("/tmp/Show.S02E16.2160p.mkv"), (2, 16))
        self.assertEqual(sources.parse_season_episode("/tmp/庆余年 第16集 4K.mp4", default_season=2), (2, 16))
        self.assertEqual(sources.parse_season_episode("/tmp/Season 3/[08] Finale.mkv"), (3, 8))

        self.assertTrue(sources.is_ad_or_archive("全集打包.zip", 5_000_000_000, kind="tv"))
        self.assertTrue(sources.is_ad_or_archive("防失联扫码加群.mp4", 500_000_000, kind="tv"))
        self.assertTrue(sources.is_ad_or_archive("tiny.mp4", 10_000_000, kind="tv"))
        self.assertFalse(sources.is_ad_or_archive("E16.mkv", 1_500_000_000, kind="tv"))
        self.assertFalse(sources.is_ad_or_archive("E16.ass", 120_000, kind="tv"))


class TestEndToEndWorkflow(unittest.TestCase):
    def test_share_watch_15_to_16_incremental(self) -> None:
        async def _run() -> None:
            store = FakeStore()
            ops = FakeOps()
            fake_cd2 = Fake115Client(
                staged_files=[
                    c115.CloudFile(id="1", name="Qing.S02E15.2160p.mkv", size=2_000_000_000),
                    c115.CloudFile(id="2", name="Qing.S02E16.2160p.mkv", size=2_100_000_000),
                    c115.CloudFile(id="3", name="Qing.S02E16.2160p.srt", size=85_000),
                    c115.CloudFile(id="4", name="宣传广告.mp4", size=5_000_000),
                    c115.CloudFile(id="5", name="字幕合集.zip", size=200_000),
                ]
            )

            snap_payload = {
                "state": True,
                "data": {"count": 16, "list": [{"n": f"E{i}.mkv", "s": 100, "cid": str(i)} for i in range(1, 17)]},
            }

            def handler(request: httpx.Request) -> httpx.Response:
                if "webapi.115.com/share/snap" in str(request.url):
                    return httpx.Response(200, json=snap_payload)
                return httpx.Response(404)

            http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            engine = plugin_mod.SubEngine(store, ops, http_client=http, client_115_factory=lambda s: fake_cd2)

            await engine.save_settings(
                plugin_mod.SettingsUpdateBody(
                    
                    cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
                    staging_root="/_mc_staging",
                    path_prefix_map="",
                )
            )
            sub = {
                "id": "sub_qing",
                "title": "庆余年",
                "kind": "tv",
                "year": 2024,
                "tmdb_id": 99999,
                "library_id": 2,
                "season": 2,
                "total_episodes": 36,
                "mode": "share_watch",
                "share_url": "https://115cdn.com/s/sw3ab89cd12",
                "share_password": "x9k2",
                "status": "active",
                "landed_episodes": ["S02E15"],
                "landed_files": ["Qing.S02E15.2160p.mkv:2000000000"],
                "last_share_fp": "old_fp_15_eps",
                "created_at": 1,
            }
            await engine.save_sub(sub)

            # Run 1: share changed (15 -> 16) -> transfers, renames ONLY E16 + srt, moves with Skip, cleans staging, scans target
            res1 = await engine.process_subscription("sub_qing")
            self.assertEqual(res1["landed"], ["S02E16"])
            self.assertEqual(len(fake_cd2.added_shares), 1)
            self.assertEqual(len(fake_cd2.moves), 1)
            moved_paths, dest, policy = fake_cd2.moves[0]
            self.assertEqual(policy, c115.CONFLICT_SKIP)
            self.assertEqual(dest, "/媒体库/剧集/庆余年 (2024) {tmdb-99999}/Season 02")
            self.assertEqual(len(moved_paths), 2)  # video + matching .srt
            renamed_names = [new_n for _, new_n in fake_cd2.renames]
            self.assertIn("庆余年 (2024) - S02E16.mkv", renamed_names)
            self.assertIn("庆余年 (2024) - S02E16.srt", renamed_names)
            self.assertEqual(len(fake_cd2.deleted_staging), 1)
            scan_calls = [p for op, p in ops.calls if op == "library.scan.start"]
            self.assertEqual(len(scan_calls), 1)
            self.assertEqual(
                scan_calls[0]["body"]["cloud_paths"],
                ["/媒体库/剧集/庆余年 (2024) {tmdb-99999}"],
            )

            # Run 2: share unchanged -> share/snap fingerprint matches -> 0 additional CD2 transfers!
            res2 = await engine.process_subscription("sub_qing")
            self.assertEqual(res2["landed"], [])
            self.assertEqual(len(fake_cd2.added_shares), 1)
            await http.aclose()

        asyncio.run(_run())

    def test_fastapi_routes(self) -> None:
        store = FakeStore()
        ops = FakeOps()
        fake_cd2 = Fake115Client()
        engine = plugin_mod.SubEngine(store, ops, client_115_factory=lambda s: fake_cd2)
        app = FastAPI()
        app.include_router(plugin_mod.build_router(engine), prefix="/api/v1/plugins/sub-115")
        client = TestClient(app)

        r = client.put(
            "/api/v1/plugins/sub-115/settings",
            json={ "cookie_115": "UID=123456_A1_1; CID=abc; SEID=def", "tg_channels": ["@NewQuark115"]},
        )
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["configured"])

        r = client.get("/api/v1/plugins/sub-115/settings")
        self.assertEqual(r.json()["cookie_115"], "***")
        self.assertEqual(r.json()["tg_channels"], ["NewQuark115"])

        r = client.post("/api/v1/plugins/sub-115/settings/test-115")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json()["valid"])

        r = client.post(
            "/api/v1/plugins/sub-115/subscriptions",
            json={"title": "钢铁侠", "kind": "movie", "year": 2008, "mode": "search"},
        )
        self.assertEqual(r.status_code, 200)
        sub_id = r.json()["id"]

        r = client.get("/api/v1/plugins/sub-115/state")
        self.assertEqual(len(r.json()["subscriptions"]), 1)

        r = client.delete(f"/api/v1/plugins/sub-115/subscriptions/{sub_id}")
        self.assertEqual(r.status_code, 200)


    def test_tg_local_cache_sync_and_match(self) -> None:
        async def _run() -> None:
            store = FakeStore()
            ops = FakeOps()
            calls: list[str] = []

            def handler(request: httpx.Request) -> httpx.Response:
                calls.append(str(request.url))
                if "after=1024" in str(request.url):
                    return httpx.Response(
                        200,
                        text="""
                        <div data-post="NewQuark115/1025">
                          <div class="tgme_widget_message_text">庆余年 第二季 第17集<br/>
                          https://115cdn.com/s/sw999999999 提取码：abcd</div>
                        </div>""",
                    )
                return httpx.Response(
                    200,
                    text="""
                    <div data-post="NewQuark115/1024">
                      <div class="tgme_widget_message_text">钢铁侠 4K Remux<br/>
                      https://115cdn.com/s/sw111111111 提取码：1234</div>
                    </div>""",
                )

            http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            engine = plugin_mod.SubEngine(store, ops, http_client=http)
            await engine.save_settings(plugin_mod.SettingsUpdateBody(tg_channels=["NewQuark115"]))

            # First sync pulls initial list and advances cursor to 1024
            r1 = await engine.sync_tg_channels()
            self.assertEqual(r1["added"], 1)
            self.assertEqual(r1["total"], 1)

            # Second sync uses ?after=1024 and merges new item without duplicates
            r2 = await engine.sync_tg_channels()
            self.assertEqual(r2["added"], 1)
            self.assertEqual(r2["total"], 2)
            self.assertTrue(any("after=1024" in u for u in calls))

            # Searching for a subscription hits local cache with ZERO new HTTP calls!
            before = len(calls)
            cands = await engine._discover_candidates(http, {"id": "sub_1", "title": "钢铁侠", "keywords": ["钢铁侠"]}, await engine.get_settings())
            self.assertEqual(len(calls), before)
            self.assertEqual(len(cands), 1)
            self.assertEqual(cands[0].password, "1234")
            await http.aclose()

        asyncio.run(_run())

    def test_channel_scoped_subscription(self) -> None:
        async def _run() -> None:
            store = FakeStore()
            ops = FakeOps()
            await store.set(
                plugin_mod.KEY_TG_CACHE,
                [
                    {"link_type": "115", "url": "https://115cdn.com/s/chA", "password": "aaaa", "title": "钢铁侠 4K", "channel": "ChannelA", "source": "tg:ChannelA"},
                    {"link_type": "115", "url": "https://115cdn.com/s/chB", "password": "bbbb", "title": "钢铁侠 1080p", "channel": "ChannelB", "source": "tg:ChannelB"},
                ],
            )
            http = httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(404)))
            engine = plugin_mod.SubEngine(store, ops, http_client=http)
            await engine.save_settings(plugin_mod.SettingsUpdateBody(tg_channels=["ChannelA", "ChannelB"]))
            cands = await engine._discover_candidates(
                http,
                {"id": "sub_iron", "title": "钢铁侠", "keywords": ["钢铁侠"], "channels": ["ChannelB"]},
                await engine.get_settings(),
            )
            self.assertEqual(len(cands), 1)
            self.assertEqual(cands[0].url, "https://115cdn.com/s/chB")
            await http.aclose()

        asyncio.run(_run())


    def test_tg_live_history_search_merges_and_dedupes(self) -> None:
        async def _run() -> None:
            store = FakeStore()
            ops = FakeOps()
            engine = plugin_mod.SubEngine(store, ops)
            await engine.save_settings(
                plugin_mod.SettingsUpdateBody(tg_channels=["dianying4k"])
            )
            await store.set(
                plugin_mod.KEY_TG_CACHE,
                [
                    {
                        "link_type": "115",
                        "url": "https://115cdn.com/s/cached1111?password=aaaa",
                        "password": "aaaa",
                        "title": "钢铁侠 1 (本地缓存)",
                        "source": "tg:dianying4k",
                        "channel": "dianying4k",
                        "synced_at": 1700000000,
                    }
                ],
                secret=False,
            )

            sample_html = """
            <div data-post="dianying4k/88">
              <div class="tgme_widget_message_text">钢铁侠 1 (本地缓存)<br/>
              https://115cdn.com/s/cached1111?password=aaaa</div>
            </div>
            <div data-post="dianying4k/89">
              <div class="tgme_widget_message_text">钢铁侠 2 4K Remux<br/>
              https://115cdn.com/s/hist222222?password=bbbb</div>
            </div>
            """

            def _handler(request: httpx.Request) -> httpx.Response:
                self.assertIn("q=%E9%92%A2%E9%93%81%E4%BE%A0", str(request.url))
                return httpx.Response(200, text=sample_html)

            mock_client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
            orig_tg_client = engine._tg_client

            async def _fake_tg_client(cfg):
                return mock_client, False

            engine._tg_client = _fake_tg_client  # type: ignore[assignment]
            try:
                res = await engine.list_tg_cache(query="钢铁侠", live=True)
            finally:
                engine._tg_client = orig_tg_client
                await mock_client.aclose()

            self.assertEqual(res["total"], 2)
            self.assertEqual(res["live_added"], 1)
            self.assertEqual(res["live_errors"], [])
            urls = [it["url"] for it in res["items"]]
            self.assertEqual(
                urls,
                [
                    "https://115cdn.com/s/cached1111?password=aaaa",
                    "https://115cdn.com/s/hist222222?password=bbbb",
                ],
            )
            self.assertTrue(res["items"][1].get("from_live"))

        asyncio.run(_run())


    def test_tg_photo_extraction_and_image_proxy_guard(self) -> None:
        sample_html = """
        <div class="tgme_widget_message" data-post="dianying4k/301">
          <a class="tgme_widget_message_photo_wrap" style="background-image:url('https://cdn4.telesco.pe/file/demo_poster.jpg')"></a>
          <div class="tgme_widget_message_text">健听女孩 (2021) 4K Remux<br/>
          https://115cdn.com/s/coda123456?password=abcd</div>
        </div>
        """
        cands, max_id = sources.parse_tg_channel_html(sample_html, "dianying4k")
        self.assertEqual(max_id, 301)
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0].image_url, "https://cdn4.telesco.pe/file/demo_poster.jpg")

        app = FastAPI()
        store = FakeStore()
        ops = FakeOps()
        engine = plugin_mod.SubEngine(store, ops)
        app.include_router(plugin_mod.build_router(engine))
        client = TestClient(app)
        bad = client.get("/tg/image", params={"url": "http://127.0.0.1/secret"})
        self.assertEqual(bad.status_code, 400)
        bad2 = client.get("/tg/image", params={"url": "https://evil.example.com/a.jpg"})
        self.assertEqual(bad2.status_code, 400)


    def test_115_cookie_share_receive_and_masking(self) -> None:
        async def _run() -> None:
            calls: list[str] = []

            def _handler(request: httpx.Request) -> httpx.Response:
                url = str(request.url)
                calls.append(url)
                self.assertIn("UID=demo", request.headers.get("cookie", ""))
                if "/files/getid" in url:
                    return httpx.Response(200, json={"state": True, "id": "99887766"})
                if "/share/snap" in url:
                    return httpx.Response(200, json={"state": True, "data": {"list": [{"fid": "111"}, {"cid": "222"}]}})
                if "/share/receive" in url:
                    body = request.content.decode("utf-8")
                    self.assertIn("share_code=sw12345678", body)
                    self.assertIn("receive_code=abcd", body)
                    self.assertIn("cid=99887766", body)
                    self.assertIn("file_id=111%2C222", body)
                    return httpx.Response(200, json={"state": True})
                return httpx.Response(404)

            async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
                cnt = await sources.receive_115_share_via_cookie(
                    client,
                    "https://115cdn.com/s/sw12345678?password=abcd",
                    "",
                    "non-numeric-id",
                    "UID=demo; CID=1; SEID=2",
                    staging_rel_path="/_mc_staging/sub_1",
                )
            self.assertEqual(cnt, 2)
            self.assertEqual(len(calls), 3)

            # Verify cookie_115 masking & preservation on "***"
            store = FakeStore()
            ops = FakeOps()
            engine = plugin_mod.SubEngine(store, ops)
            await engine.save_settings(plugin_mod.SettingsUpdateBody(cookie_115="UID=secret"))
            await engine.save_settings(plugin_mod.SettingsUpdateBody(cookie_115="***"))
            s = await engine.get_settings()
            self.assertEqual(s.cookie_115, "UID=secret")

        asyncio.run(_run())


    def test_deliver_endpoint_recognizes_links_and_non_links(self) -> None:
        app = FastAPI()
        store = FakeStore()
        ops = FakeOps()
        fake_cd2 = Fake115Client()
        engine = plugin_mod.SubEngine(store, ops, client_115_factory=lambda s: fake_cd2)
        asyncio.run(
            engine.save_settings(
                plugin_mod.SettingsUpdateBody(
                    
                    cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
                    staging_root="/_mc_staging",
                    path_prefix_map="",
                )
            )
        )
        app.include_router(plugin_mod.build_router(engine))
        client = TestClient(app)

        # 1. Plain chat text with no link
        r0 = client.post("/deliver", json={"text": "今天天气不错"})
        self.assertEqual(r0.status_code, 200)
        self.assertFalse(r0.json()["recognized"])

        # 2. Raw TG message with 115 share link + password
        r1 = client.post(
            "/deliver",
            json={"text": "钢铁侠 4K Remux\nhttps://115cdn.com/s/swironman12 提取码：ab12"},
        )
        self.assertEqual(r1.status_code, 200)
        d1 = r1.json()
        self.assertTrue(d1["recognized"])
        self.assertEqual(d1["link_type"], "115")
        self.assertEqual(d1["password"], "ab12")
        self.assertIn("swironman12", d1["url"])

        # 3. Raw ed2k link
        r2 = client.post(
            "/deliver",
            json={
                "text": "ed2k://|file|Iron.Man.2008.2160p.mkv|4294967296|0123456789ABCDEF0123456789ABCDEF|/"
            },
        )
        self.assertEqual(r2.status_code, 200)
        d2 = r2.json()
        self.assertTrue(d2["recognized"])
        self.assertEqual(d2["link_type"], "ed2k")


    def test_115_qr_login_helpers(self) -> None:
        async def _run() -> None:
            def _handler(request: httpx.Request) -> httpx.Response:
                url = str(request.url)
                if "/token/" in url:
                    return httpx.Response(200, json={"data": {"uid": "u_demo", "time": 123, "sign": "abc"}})
                if "/1.0/qrcode" in url:
                    return httpx.Response(200, content=b"\x89PNG\r\n\x1a\nFAKE")
                if "/get/status/" in url:
                    return httpx.Response(200, json={"data": {"status": 2}})
                if "/login/qrcode/" in url:
                    return httpx.Response(200, json={"data": {"cookie": {"UID": "u1", "CID": "c1", "SEID": "s1"}}})
                return httpx.Response(404)

            async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
                started = await sources.qr_115_start(client, app="wechatmini")
                self.assertEqual(started["uid"], "u_demo")
                self.assertTrue(started["png_data_url"].startswith("data:image/png;base64,"))
                st = await sources.qr_115_status(client, "u_demo", 123, "abc")
                self.assertEqual(st, 2)
                ck = await sources.qr_115_finish(client, "wechatmini", "u_demo")
                self.assertEqual(ck, "UID=u1; CID=c1; SEID=s1")

        asyncio.run(_run())


    def test_update_subscription_endpoint(self) -> None:
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        class _MemStore:
            def __init__(self) -> None:
                self._d = {}

            async def get(self, key: str, default=None):
                return self._d.get(key, default)

            async def set(self, key: str, val, secret: bool = False) -> None:
                self._d[key] = val

        class _DummyOps:
            async def call(self, name: str, params=None):
                return {}

        class _DummyLogger:
            def info(self, *a, **k): pass
            def warning(self, *a, **k): pass
            def error(self, *a, **k): pass

        class _DummyCtx:
            def __init__(self) -> None:
                self.store = _MemStore()
                self.ops = _DummyOps()
                self.logger = _DummyLogger()
                self.router = None

            def include_router(self, router) -> None:
                self.router = router

        ctx = _DummyCtx()
        engine = plugin_mod.SubEngine(ctx.store, ctx.ops)
        router = plugin_mod.build_router(engine)
        app = FastAPI()
        app.include_router(router)
        client = TestClient(app)

        # Create a subscription first
        r_create = client.post("/subscriptions", json={
            "title": "三体",
            "kind": "tv",
            "season": 1,
            "mode": "search",
            "keywords": ["三体"],
        })
        self.assertEqual(r_create.status_code, 200)
        sub_id = r_create.json()["id"]

        # Update settings via PUT
        r_upd = client.put(f"/subscriptions/{sub_id}", json={
            "mode": "share_watch",
            "status": "paused",
            "season": 2,
            "total_episodes": 24,
            "library_id": 5,
            "keywords": ["三体", "Three-Body"],
            "channels": ["@GWEB115Push", "dianying4k"],
            "share_url": "https://115cdn.com/s/sw987654321?password=abcd",
            "clear_error": True,
        })
        self.assertEqual(r_upd.status_code, 200)
        upd = r_upd.json()
        self.assertEqual(upd["mode"], "share_watch")
        self.assertEqual(upd["status"], "paused")
        self.assertEqual(upd["season"], 2)
        self.assertEqual(upd["total_episodes"], 24)
        self.assertEqual(upd["library_id"], 5)
        self.assertEqual(upd["keywords"], ["三体", "Three-Body"])
        self.assertEqual(upd["channels"], ["GWEB115Push", "dianying4k"])
        self.assertIn("https://115cdn.com/s/sw987654321", upd["share_url"])
        self.assertEqual(upd["share_password"], "abcd")

        # Clearing library_id and total_episodes
        r_clr = client.put(f"/subscriptions/{sub_id}", json={"library_id": None, "total_episodes": None})
        self.assertEqual(r_clr.status_code, 200)
        self.assertIsNone(r_clr.json()["library_id"])
        self.assertIsNone(r_clr.json()["total_episodes"])

        # 404 for missing sub
        r_404 = client.put("/subscriptions/sub_missing", json={"status": "active"})
        self.assertEqual(r_404.status_code, 404)



    def test_auto_library_uses_native_resolve_target(self) -> None:
        async def _run() -> None:
            class _Store:
                async def get(self, key: str, default=None):
                    return default
                async def set(self, key: str, val, secret: bool = False):
                    pass

            class _Ops:
                def __init__(self) -> None:
                    self.calls = []

                async def call(self, op: str, params=None):
                    self.calls.append((op, params))
                    if op == "dl.resolve-target":
                        # Native MovieClaw routing assigns 雪中悍刀行 (CN anime) to 国产动漫 (id=20), NOT 欧美动漫 (id=10)
                        return {"status": "ready", "library_id": 20, "library_name": "国产动漫", "route_matched": True}
                    if op == "library.list":
                        return {
                            "items": [
                                {"id": 10, "name": "欧美动漫", "kind": "tv", "cloud_folders": [{"display_path": "/媒体库/欧美动漫"}]},
                                {"id": 20, "name": "国产动漫", "kind": "tv", "cloud_folders": [{"display_path": "/媒体库/国产动漫"}]},
                            ]
                        }
                    return {}

            ops = _Ops()
            engine = plugin_mod.SubEngine(_Store(), ops)
            settings = plugin_mod.PluginSettings(path_prefix_map="")
            sub = {"id": "sub_1", "title": "雪中悍刀行", "kind": "tv", "year": 2026, "tmdb_id": 245678, "season": 1, "library_id": None}
            target = await engine.resolve_target_paths(sub, settings)
            self.assertEqual(target["library_id"], 20)
            self.assertEqual(target["library_name"], "国产动漫")
            self.assertIn("/媒体库/国产动漫/", target["dest_dir"])

        asyncio.run(_run())



    def test_search_resources_merges_pansou_and_tg(self) -> None:
        class _Store:
            def __init__(self) -> None:
                self._d = {
                    plugin_mod.KEY_SETTINGS: {
                        "pansou_url": "http://pansou.local",
                        "tg_channels": ["GWEB115Push"],
                    },
                    plugin_mod.KEY_TG_CACHE: [
                        {
                            "channel": "GWEB115Push",
                            "msg_id": 101,
                            "title": "雪中悍刀行 4K 第01集",
                            "url": "https://115cdn.com/s/sw_tg_only",
                            "password": "aaaa",
                            "link_type": "115",
                            "synced_at": 1700000000,
                        },
                        {
                            "channel": "GWEB115Push",
                            "msg_id": 102,
                            "title": "雪中悍刀行 重复链接",
                            "url": "https://115cdn.com/s/sw_dup",
                            "password": "bbbb",
                            "link_type": "115",
                            "synced_at": 1700000001,
                        },
                    ],
                }

            async def get(self, key: str, default=None):
                return self._d.get(key, default)

            async def set(self, key: str, val, secret: bool = False) -> None:
                self._d[key] = val

        class _Ops:
            async def call(self, op: str, params=None):
                return {}

        def _handler(request: httpx.Request) -> httpx.Response:
            if "pansou.local" in str(request.url):
                return httpx.Response(200, json={
                    "code": 0,
                    "data": {
                        "merged_by_type": {
                            "115": [
                                {"url": "https://115cdn.com/s/sw_dup", "password": "bbbb", "note": "雪中悍刀行 PanSou 4K"},
                                {"url": "https://115cdn.com/s/sw_ps_only", "password": "cccc", "note": "雪中悍刀行 全集"},
                            ]
                        }
                    }
                })
            return httpx.Response(404)

        http = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
        engine = plugin_mod.SubEngine(_Store(), _Ops(), http_client=http)
        app = FastAPI()
        app.include_router(plugin_mod.build_router(engine))
        client = TestClient(app)

        r = client.get("/search-resources", params={"q": "雪中悍刀行"})
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertEqual(body["counts"]["pansou"], 2)
        self.assertEqual(body["counts"]["tg"], 1)  # sw_dup deduped
        self.assertEqual(body["counts"]["total"], 3)
        sources_set = {it["source"] for it in body["items"]}
        self.assertEqual(sources_set, {"pansou", "tg"})



    def test_auto_library_handles_ambiguous_resolve_target_and_search_title_norm(self) -> None:
        class _Store:
            async def get(self, key: str, default=None):
                return default
            async def set(self, key: str, val, secret: bool = False):
                pass

        class _Ops:
            async def call(self, op: str, params=None):
                if op == "search.titles":
                    return {
                        "titles": [
                            {
                                "title_ref": "tmdb:tv:245678",
                                "provider": "tmdb",
                                "external_id": "245678",
                                "media_type": "tv",
                                "title": "雪中悍刀行",
                                "release_year": 2026,
                                "poster_url": "https://img/p.jpg",
                            }
                        ]
                    }
                if op == "dl.resolve-target":
                    # Simulate missing year -> first call returns ambiguous with candidates; second call with selected_tmdb_id returns ready
                    if not (params or {}).get("selected_tmdb_id"):
                        return {
                            "status": "ambiguous",
                            "candidates": [
                                {"tmdb_id": 245678, "kind": "tv", "title": "雪中悍刀行", "year": 2026},
                            ],
                        }
                    return {"status": "ready", "library_id": 20, "library_name": "国产动漫", "route_matched": True}
                return {}

        engine = plugin_mod.SubEngine(_Store(), _Ops())
        app = FastAPI()
        app.include_router(plugin_mod.build_router(engine))
        client = TestClient(app)

        # 1) /search-title normalizes external_id -> tmdb_id and release_year -> year
        r1 = client.post("/search-title", json={"query": "雪中悍刀行"})
        self.assertEqual(r1.status_code, 200)
        t0 = r1.json()["titles"][0]
        self.assertEqual(t0["tmdb_id"], 245678)
        self.assertEqual(t0["year"], 2026)

        # 2) Even if year & tmdb_id are omitted, ambiguous -> candidate confirm resolves library_id=20
        lib_id = asyncio.run(engine.resolve_auto_library_id("雪中悍刀行", "tv", year=None, tmdb_id=None))
        self.assertEqual(lib_id, 20)


class TestV020RoutingAndPreview(unittest.TestCase):
    def test_preview_download_routing_works_with_zero_downloaders_and_aligns_entry_dir(self) -> None:
        async def _run() -> None:
            class _Ops:
                def __init__(self) -> None:
                    self.calls: list[tuple[str, Any]] = []

                async def call(self, op: str, params=None):
                    self.calls.append((op, params))
                    if op == "subscriptions.preview-download-routing":
                        # MovieClaw returns ok=False when no downloader is configured,
                        # yet still returns accurate library_id, route_matched, route_reason, entry_dir!
                        return {
                            "ok": False,
                            "library_id": 22,
                            "library_name": "国漫库",
                            "route_matched": True,
                            "route_reason": "匹配收藏范围：地区=CN, 类型=动画",
                            "entry_dir": "/媒体库/国漫/凡人修仙传 (2020)",
                            "warnings": ["未配置任何可用下载器"],
                        }
                    if op == "library.list":
                        return {
                            "items": [
                                {"id": 10, "name": "欧美动漫", "kind": "tv", "is_default": False, "match_rules": [{"genres": [16]}], "cloud_folders": [{"display_path": "/媒体库/欧美动漫"}]},
                                {
                                    "id": 22,
                                    "name": "国漫库",
                                    "kind": "tv",
                                    "is_default": False,
                                    "match_rules": [{"genres": [16], "origin_countries": ["CN"]}],
                                    "cloud_folders": [
                                        {"display_path": "/媒体库/国漫_备份", "is_primary": False},
                                        {"display_path": "/媒体库/国漫", "is_primary": True},
                                    ],
                                },
                            ]
                        }
                    return {}

            ops = _Ops()
            engine = plugin_mod.SubEngine(FakeStore(), ops)
            settings = plugin_mod.PluginSettings(
                staging_root="/_mc_staging",
                path_prefix_map="",
            )
            sub = {"id": "sub_fr", "title": "凡人修仙传", "kind": "tv", "year": 2020, "tmdb_id": 106449, "season": 1, "library_id": None}
            info = await engine.resolve_target_paths(sub, settings)
            self.assertEqual(info["library_id"], 22)
            self.assertTrue(info["route_matched"])
            self.assertIn("地区=CN", info["route_reason"])
            # Uses is_primary=True folder + aligns with MovieClaw's entry_dir basename!
            self.assertEqual(info["mc_entry_path"], "/媒体库/国漫/凡人修仙传 (2020)")
            self.assertEqual(info["dest_dir"], "/媒体库/国漫/凡人修仙传 (2020)/Season 01")
            self.assertTrue(info["mapping_ok"])
            self.assertTrue(info["mapping_ok"])
            self.assertEqual(info["warning"], "")
            # Should NOT even need to call dl.resolve-target when preview-download-routing succeeded
            self.assertFalse(any(op == "dl.resolve-target" for op, _ in ops.calls))

        asyncio.run(_run())

    def test_strict_default_fallback_and_dl_resolve_target_guard(self) -> None:
        async def _run() -> None:
            class _Ops:
                async def call(self, op: str, params=None):
                    if op == "subscriptions.preview-download-routing":
                        raise RuntimeError("unavailable")
                    if op == "dl.resolve-target":
                        # Host mistakenly converged to a DIFFERENT tmdb_id -> must be rejected!
                        return {"status": "ready", "tmdb_id": 999999, "library_id": 10, "library_name": "欧美动漫"}
                    if op == "library.list":
                        return {
                            "items": [
                                {"id": 10, "name": "欧美动漫", "kind": "tv", "is_default": False, "match_rules": [{"genres": [16]}], "primary_root": "/媒体库/欧美动漫"},
                                {"id": 30, "name": "默认剧集", "kind": "tv", "is_default": True, "match_rules": [], "primary_root": "/媒体库/剧集"},
                            ]
                        }
                    return {}

            engine = plugin_mod.SubEngine(FakeStore(), _Ops())
            settings = plugin_mod.PluginSettings(staging_root="/_mc_staging", path_prefix_map="")
            sub = {"id": "sub_x", "title": "雪中悍刀行", "kind": "tv", "year": 2021, "tmdb_id": 123456, "season": 1, "library_id": None}
            info = await engine.resolve_target_paths(sub, settings)
            # Must reject mismatched tmdb_id=999999 and fall back to is_default=True (id=30), NOT 欧美动漫 (id=10)!
            self.assertEqual(info["library_id"], 30)
            self.assertEqual(info["library_name"], "默认剧集")
            self.assertFalse(info["route_matched"])

        asyncio.run(_run())

    def test_preview_route_endpoint_and_update_back_to_auto_recomputes(self) -> None:
        class _Ops:
            async def call(self, op: str, params=None):
                if op == "subscriptions.preview-download-routing":
                    return {
                        "ok": False,
                        "library_id": 22,
                        "library_name": "国漫库",
                        "route_matched": True,
                        "route_reason": "命中规则：国漫",
                        "entry_dir": "/媒体库/国漫/雪中悍刀行 (2026) {tmdb-245678}",
                    }
                if op == "library.list":
                    return {
                        "items": [
                            {"id": 10, "name": "国产剧", "kind": "tv", "is_default": False, "cloud_folders": [{"display_path": "/媒体库/国产剧", "is_primary": True}]},
                            {"id": 22, "name": "国漫库", "kind": "tv", "is_default": False, "cloud_folders": [{"display_path": "/媒体库/国漫", "is_primary": True}]},
                        ]
                    }
                return {}

        store = FakeStore()
        engine = plugin_mod.SubEngine(store, _Ops())
        app = FastAPI()
        app.include_router(plugin_mod.build_router(engine))
        client = TestClient(app)

        # Configure mapping that omits /媒体库 to trigger unmapped warning first
        client.put("/settings", json={"staging_root": "/_mc_staging", "path_prefix_map": "/其他=/115open/其他"})
        rp_warn = client.post("/preview-route", json={"title": "雪中悍刀行", "kind": "tv", "year": 2026, "tmdb_id": 245678, "season": 1})
        self.assertEqual(rp_warn.status_code, 200)
        self.assertFalse(rp_warn.json()["mapping_ok"])
        self.assertIn("未命中路径前缀映射规则", rp_warn.json()["warning"])

        # Fix mapping -> clean preview
        client.put("/settings", json={"path_prefix_map": ""})
        rp_ok = client.post("/preview-route", json={"title": "雪中悍刀行", "kind": "tv", "year": 2026, "tmdb_id": 245678, "season": 1})
        self.assertEqual(rp_ok.status_code, 200)
        self.assertEqual(rp_ok.json()["library_id"], 22)
        self.assertTrue(rp_ok.json()["mapping_ok"])

        # Create manual sub (id=10), then PUT library_id=None -> immediately recomputes to 22!
        sub = client.post("/subscriptions", json={"title": "雪中悍刀行", "kind": "tv", "year": 2026, "tmdb_id": 245678, "library_id": 10}).json()
        self.assertEqual(sub["library_id"], 10)
        self.assertFalse(sub["auto_library"])

        upd = client.put(f"/subscriptions/{sub['id']}", json={"library_id": None}).json()
        self.assertTrue(upd["auto_library"])
        self.assertEqual(upd["library_id"], 22)
        self.assertTrue(upd["route_matched"])


class TestV020AntiMismatchFourDefenses(unittest.TestCase):
    def test_search_title_detects_anime_and_homonym_conflict(self) -> None:
        class _Ops:
            async def call(self, op: str, params=None):
                if op == "search.titles":
                    return {
                        "titles": [
                            {"external_id": "2001", "media_type": "tv", "title": "雪中悍刀行", "release_year": 2021, "genre_ids": [18, 10759]},
                            {"external_id": "2002", "media_type": "tv", "title": "雪中悍刀行", "release_year": 2026, "genre_ids": [16, 10759]},
                        ]
                    }
                return {}

        engine = plugin_mod.SubEngine(FakeStore(), _Ops())
        titles = asyncio.run(engine.search_tmdb_titles("雪中悍刀行"))
        self.assertEqual(len(titles), 2)
        self.assertFalse(titles[0]["is_anime"])
        self.assertTrue(titles[1]["is_anime"])
        self.assertTrue(titles[0]["has_homonym_conflict"])
        self.assertTrue(titles[1]["has_homonym_conflict"])

    def test_four_defenses_in_background_search_and_snap_precheck(self) -> None:
        async def _run() -> None:
            store = FakeStore()
            ops = FakeOps()
            fake_cd2 = Fake115Client(
                staged_files=[
                    c115.CloudFile(id="v1", name="XueZhong.2026.S01E01.4K.mkv", size=2_000_000_000),
                ]
            )
            # Pre-seed TG cache with 5 candidates targeting each defense!
            await store.set(
                plugin_mod.KEY_TG_CACHE_INDEX,
                ["testch"],
            )
            await store.set(
                "tg_ch_testch",
                [
                    # 1. Defense 1 (Year mismatch: 2021 vs 2026)
                    {"link_type": "115", "url": "https://115cdn.com/s/swyr2021aaa", "password": "aaaa", "title": "雪中悍刀行 (2021) 4K 高码", "channel": "testch", "source": "tg:testch"},
                    # 2. Defense 2 (Anime vs live-action mutex: 真人版)
                    {"link_type": "115", "url": "https://115cdn.com/s/swlivebbbbb", "password": "bbbb", "title": "雪中悍刀行 真人版 陆剧 张若昀主演", "channel": "testch", "source": "tg:testch"},
                    # 3. Defense 4 (Ambiguous homonym: no year, no anime signal)
                    {"link_type": "115", "url": "https://115cdn.com/s/swvaguecccc", "password": "cccc", "title": "雪中悍刀行 4K HDR", "channel": "testch", "source": "tg:testch"},
                    # 4. Defense 3 (Title says 动漫, but share/snap real files reveal 2021 真人版!)
                    {"link_type": "115", "url": "https://115cdn.com/s/swfakeanime", "password": "dddd", "title": "雪中悍刀行 动漫 4K", "channel": "testch", "source": "tg:testch"},
                    # 5. Legitimate anime candidate!
                    {"link_type": "115", "url": "https://115cdn.com/s/swgoodanime", "password": "eeee", "title": "雪中悍刀行 2026 国漫 动画版 S01 4K", "channel": "testch", "source": "tg:testch"},
                ],
            )

            def _handler(request: httpx.Request) -> httpx.Response:
                u = str(request.url)
                if "swfakeanime" in u:
                    return httpx.Response(200, json={
                        "state": True,
                        "data": {
                            "shareinfo": {"share_title": "雪中悍刀行 2021 真人剧全集"},
                            "list": [{"n": "雪中悍刀行.2021.真人版.S01E01.mkv", "s": 2_000_000_000, "fid": "1"}],
                        },
                    })
                if "swgoodanime" in u:
                    return httpx.Response(200, json={
                        "state": True,
                        "data": {
                            "shareinfo": {"share_title": "雪中悍刀行 2026 动画版"},
                            "list": [{"n": "雪中悍刀行.2026.动漫.S01E01.mkv", "s": 2_000_000_000, "fid": "2"}],
                        },
                    })
                return httpx.Response(404)

            http = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
            engine = plugin_mod.SubEngine(store, ops, http_client=http, client_115_factory=lambda s: fake_cd2)
            await engine.save_settings(plugin_mod.SettingsUpdateBody(
                
                cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
                staging_root="/_mc_staging",
                path_prefix_map="",
                tg_channels=["testch"],
            ))
            await engine.save_sub({
                "id": "sub_xz_anime",
                "title": "雪中悍刀行",
                "kind": "tv",
                "year": 2026,
                "tmdb_id": 2002,
                "library_id": 2,
                "season": 1,
                "mode": "search",
                "keywords": ["雪中悍刀行"],
                "is_anime": True,
                "has_homonym_conflict": True,
                "status": "active",
                "landed_episodes": [],
                "landed_files": [],
                "tried_urls": [],
                "created_at": 1,
            })

            res = await engine.process_subscription("sub_xz_anime")
            self.assertEqual(res["landed"], ["S01E01"])
            # ONLY the legitimate anime share should have been passed to CD2!
            self.assertEqual(len(fake_cd2.added_shares), 1)
            self.assertIn("swgoodanime", fake_cd2.added_shares[0][0])
            st = res["stats"]
            self.assertEqual(st.get("year_mismatch"), 2)  # swyr2021aaa + swfakeanime inside Defense 3
            self.assertEqual(st.get("live_action_excluded"), 1)  # swlivebbbbb
            self.assertEqual(st.get("ambiguous_homonym"), 1)
            self.assertEqual(st.get("snap_rejected"), 1)
            await http.aclose()

        asyncio.run(_run())


class TestV020TitleCleanerAndDeliverInbox(unittest.TestCase):
    def test_title_cleaner_edge_cases_and_hash_password(self) -> None:
        self.assertEqual(sources.extract_clean_title("🎬 《2012》 4K REMUX 中字"), "2012")
        self.assertEqual(sources.extract_clean_title("【电影】1917 (2019) 4K HDR"), "1917")
        self.assertEqual(sources.extract_clean_title("银翼杀手 2049 (2017) 2160p"), "银翼杀手 2049")
        self.assertEqual(sources.extract_clean_title("《4K影视屋推荐》\n《奥本海默》 2023 IMAX"), "奥本海默")
        p = sources.parse_raw_title("The Bear / 熊家餐馆 S03E01 2160p")
        self.assertEqual(p.clean_title, "熊家餐馆")
        self.assertIn("The Bear", p.aliases)
        self.assertEqual(p.season, 3)
        self.assertTrue(sources.is_collection_pack("漫威电影宇宙全集 23部合集 4K"))
        cands = sources.extract_candidates_from_text("https://115cdn.com/s/swabcdef123#z9x8")
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0].password, "z9x8")

    def test_deliver_confidence_gate_homonym_pack_snap_and_inbox_confirm(self) -> None:
        events: list[tuple[str, dict[str, Any]]] = []

        async def _emit(name: str, payload: dict[str, Any]) -> None:
            events.append((name, payload))

        class _Ops:
            def __init__(self) -> None:
                self.ops_called: list[str] = []

            async def call(self, op: str, params=None):
                self.ops_called.append(op)
                if op == "search.titles":
                    q = (params or {}).get("query") or ""
                    if "雪中悍刀行" in q:
                        return {
                            "titles": [
                                {"external_id": "2001", "media_type": "tv", "title": "雪中悍刀行", "release_year": 2021, "genre_ids": [18]},
                                {"external_id": "2002", "media_type": "tv", "title": "雪中悍刀行", "release_year": 2026, "genre_ids": [16]},
                            ]
                        }
                    if "奥本海默" in q:
                        return {
                            "titles": [
                                {"external_id": "872585", "media_type": "movie", "title": "奥本海默", "release_year": 2023, "genre_ids": [18]},
                            ]
                        }
                    return {"titles": []}
                if op == "library.list":
                    return {"items": [{"id": 1, "name": "默认电影", "kind": "movie", "is_default": True, "cloud_folders": [{"display_path": "/媒体库/电影", "is_primary": True}]},
                                      {"id": 2, "name": "默认剧集", "kind": "tv", "is_default": True, "cloud_folders": [{"display_path": "/媒体库/剧集", "is_primary": True}]}]}
                if op == "library.scan.start":
                    return {"ok": True}
                return {}

        def _handler(request: httpx.Request) -> httpx.Response:
            if "swpurelink12" in str(request.url):
                return httpx.Response(200, json={
                    "state": True,
                    "data": {"shareinfo": {"share_title": "奥本海默 (2023) 4K"}, "list": [{"n": "Oppenheimer.2023.2160p.mkv", "s": 8_000_000_000}]},
                })
            return httpx.Response(404)

        ops = _Ops()
        fake_cd2 = Fake115Client(staged_files=[c115.CloudFile(id="m1", name="Oppenheimer.2023.2160p.mkv", size=8_000_000_000)])
        http = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
        engine = plugin_mod.SubEngine(FakeStore(), ops, http_client=http, client_115_factory=lambda s: fake_cd2, emit_event=_emit)
        asyncio.run(engine.save_settings(plugin_mod.SettingsUpdateBody(
            
            cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
            staging_root="/_mc_staging",
            path_prefix_map="",
        )))
        app = FastAPI()
        app.include_router(plugin_mod.build_router(engine))
        client = TestClient(app)

        # 1. Homonym anime + live-action without year/signal -> Ambiguous -> pending_inbox (NO silent ingest!)
        r_amb = client.post("/deliver", json={"text": "雪中悍刀行 https://115cdn.com/s/sw_amb123?password=1111"})
        self.assertEqual(r_amb.status_code, 200)
        self.assertEqual(r_amb.json()["status"], "pending_confirmation")
        self.assertEqual(r_amb.json()["confidence"], "ambiguous")
        self.assertEqual(len(r_amb.json()["candidates"]), 2)
        self.assertEqual(len(fake_cd2.added_shares), 0)
        # Verify search.titles was called, NOT nonexistent media.search!
        self.assertIn("search.titles", ops.ops_called)
        self.assertNotIn("media.search", ops.ops_called)
        self.assertTrue(any(ev == "sub-115.pending" for ev, _ in events))

        # 2. Multi-movie collection pack -> pending_inbox (confidence="pack")
        r_pack = client.post("/deliver", json={"text": "诺兰电影合集10部合集 https://115cdn.com/s/sw_pack123"})
        self.assertEqual(r_pack.json()["status"], "pending_confirmation")
        self.assertEqual(r_pack.json()["confidence"], "pack")
        self.assertEqual(client.get("/inbox").json()["total"], 2)

        # 3. Dismiss pack item from inbox
        pack_id = r_pack.json()["inbox_id"]
        self.assertEqual(client.delete(f"/inbox/{pack_id}").status_code, 200)
        self.assertEqual(client.get("/inbox").json()["total"], 1)

        # 4. Confirm homonym item via /inbox/{id}/confirm -> ingests!
        amb_id = r_amb.json()["inbox_id"]
        fake_cd2.staged_files = [c115.CloudFile(id="e1", name="XueZhong.S01E01.mkv", size=2_000_000_000)]
        r_conf = client.post(f"/inbox/{amb_id}/confirm", json={
            "title": "雪中悍刀行", "kind": "tv", "year": 2026, "tmdb_id": 2002, "is_anime": True, "season": 1
        })
        self.assertEqual(r_conf.status_code, 200)
        self.assertEqual(r_conf.json()["status"], "ingested")
        self.assertEqual(client.get("/inbox").json()["total"], 0)

        # 5. Pure 115 link (no title in text) -> share/snap recovers 《奥本海默》 -> unique high confidence -> auto-ingests!
        fake_cd2.staged_files = [c115.CloudFile(id="m1", name="Oppenheimer.2023.2160p.mkv", size=8_000_000_000)]
        r_pure = client.post("/deliver", json={"text": "https://115cdn.com/s/swpurelink12?password=abcd"})
        self.assertEqual(r_pure.status_code, 200)
        self.assertEqual(r_pure.json()["status"], "ingested")
        self.assertEqual(r_pure.json()["title"], "奥本海默")


class TestV020MultiSeasonUpgradeQuotaAndBaseline(unittest.TestCase):
    def test_multi_season_isolation_and_dynamic_season_routing(self) -> None:
        async def _run() -> None:
            ops = FakeOps()
            settings = plugin_mod.PluginSettings(
                
                cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
                staging_root="/_mc_staging",
                path_prefix_map="",
            )
            files = [
                c115.CloudFile(id="1", name="Show.S01E01.2160p.mkv", size=2_000_000_000),
                c115.CloudFile(id="2", name="Show.S02E01.2160p.mkv", size=2_000_000_000),
                c115.CloudFile(id="3", name="Show.S00E01.OVA.mkv", size=1_500_000_000),
            ]

            # Case A: allow_multi_season=False (default) -> ONLY S01E01 lands, S02E01 & S00E01 blocked!
            cd2_a = Fake115Client(staged_files=files)
            eng_a = plugin_mod.SubEngine(FakeStore(), ops, client_115_factory=lambda s: cd2_a)
            await eng_a.save_settings(plugin_mod.SettingsUpdateBody(**settings.model_dump()))
            await eng_a.save_sub({
                "id": "sub_s1", "title": "庆余年", "kind": "tv", "year": 2024, "tmdb_id": 99999,
                "library_id": 2, "season": 1, "allow_multi_season": False, "mode": "oneshot",
                "share_url": "https://115cdn.com/s/sw_ms1", "status": "active",
            })
            res_a = await eng_a.process_subscription("sub_s1")
            self.assertEqual(res_a["landed"], ["S01E01"])
            self.assertEqual(res_a["stats"].get("other_season"), 1)
            self.assertEqual(res_a["stats"].get("special_filtered"), 1)
            self.assertEqual(len(cd2_a.moves), 1)
            self.assertTrue(cd2_a.moves[0][1].endswith("/Season 01"))

            # Case B: allow_multi_season=True -> S01E01 -> Season 01/, S02E01 -> Season 02/!
            cd2_b = Fake115Client(staged_files=files)
            eng_b = plugin_mod.SubEngine(FakeStore(), ops, client_115_factory=lambda s: cd2_b)
            await eng_b.save_settings(plugin_mod.SettingsUpdateBody(**settings.model_dump()))
            await eng_b.save_sub({
                "id": "sub_ms", "title": "庆余年", "kind": "tv", "year": 2024, "tmdb_id": 99999,
                "library_id": 2, "season": 1, "allow_multi_season": True, "mode": "oneshot",
                "share_url": "https://115cdn.com/s/sw_ms2", "status": "active",
            })
            res_b = await eng_b.process_subscription("sub_ms")
            self.assertEqual(res_b["landed"], ["S01E01", "S02E01"])
            dests = sorted(d for _, d, _ in cd2_b.moves)
            self.assertTrue(dests[0].endswith("/Season 01"))
            self.assertTrue(dests[1].endswith("/Season 02"))

        asyncio.run(_run())

    def test_cloud_baseline_dedup_quality_scoring_best_version_and_quota(self) -> None:
        # Quality scoring: 无中字 / 生肉 must NOT get Chinese subtitle bonus
        _, sc_raw, _ = sources.score_media_quality("Movie.2024.2160p.WEB-DL.无中字.mkv", prefer_chinese_sub=True)
        _, sc_chs, _ = sources.score_media_quality("Movie.2024.2160p.WEB-DL.简繁中字.mkv", prefer_chinese_sub=True)
        self.assertGreater(sc_chs, sc_raw)

        # Safe replace path guard
        with self.assertRaises(c115.Cloud115Error):
            c115.validate_safe_replace_file_path("/媒体库/其他/a.mkv", "/媒体库/剧集/庆余年")

        async def _run() -> None:
            ops = FakeOps()
            existing_path = "/媒体库/剧集/庆余年 (2024) {tmdb-99999}/Season 01/庆余年 (2024) - S01E01.mp4"
            cloud_baseline_files = [
                c115.CloudFile(id="old1", name="庆余年 (2024) - S01E01.mp4", full_path=existing_path, size=1_000_000_000),
            ]
            staged = [
                c115.CloudFile(id="new1", name="Qing.S01E01.2160p.REMUX.DV.mkv", size=4_000_000_000),
                c115.CloudFile(id="new2", name="Qing.S01E02.2160p.mkv", size=2_000_000_000),
                c115.CloudFile(id="new3", name="Qing.S01E03.2160p.mkv", size=2_000_000_000),
            ]

            # 1. best_version=False -> S01E01 skipped via cloud baseline dedup; quota=1 lands ONLY S01E02!
            cd2_no_up = Fake115Client(staged_files=staged, cloud_files=cloud_baseline_files)
            eng1 = plugin_mod.SubEngine(FakeStore(), ops, client_115_factory=lambda s: cd2_no_up)
            await eng1.save_settings(plugin_mod.SettingsUpdateBody(
                 cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
                staging_root="/_mc_staging", path_prefix_map="",
                max_transfer_per_sync=1,
            ))
            await eng1.save_sub({
                "id": "sub_dedup", "title": "庆余年", "kind": "tv", "year": 2024, "tmdb_id": 99999,
                "library_id": 2, "season": 1, "best_version": False, "mode": "oneshot",
                "share_url": "https://115cdn.com/s/sw_dedup", "status": "active",
            })
            r1 = await eng1.process_subscription("sub_dedup")
            self.assertEqual(r1["landed"], ["S01E02"])
            self.assertEqual(r1["stats"].get("already_landed"), 1)
            self.assertEqual(r1["stats"].get("quota_skipped"), 1)
            self.assertEqual(cd2_no_up.deleted_replaced, [])

            # 2. best_version=True -> upgrades S01E01 (moves new .mkv FIRST, then deletes old .mp4!)
            cd2_up = Fake115Client(staged_files=[staged[0]], cloud_files=cloud_baseline_files)
            eng2 = plugin_mod.SubEngine(FakeStore(), ops, client_115_factory=lambda s: cd2_up)
            await eng2.save_settings(plugin_mod.SettingsUpdateBody(
                 cookie_115="UID=123456_A1_1; CID=abc; SEID=def",
                staging_root="/_mc_staging", path_prefix_map="",
            ))
            await eng2.save_sub({
                "id": "sub_up", "title": "庆余年", "kind": "tv", "year": 2024, "tmdb_id": 99999,
                "library_id": 2, "season": 1, "best_version": True, "mode": "oneshot",
                "share_url": "https://115cdn.com/s/sw_up", "status": "active",
            })
            r2 = await eng2.process_subscription("sub_up")
            self.assertEqual(r2["landed"], ["S01E01(洗版)"])
            self.assertEqual(r2["stats"].get("upgraded"), 1)
            self.assertEqual(cd2_up.deleted_replaced, [existing_path])
            # Crucial safety invariant: MOVE must happen BEFORE DELETE!
            self.assertEqual(len(cd2_up.op_order), 2)
            self.assertTrue(cd2_up.op_order[0].startswith("move:"))
            self.assertTrue(cd2_up.op_order[1].startswith("delete_replaced:"))

        asyncio.run(_run())


class TestV020SplitKeyStorageAndTgNames(unittest.TestCase):
    def test_legacy_migration_and_64kb_stress(self) -> None:
        async def _run() -> None:
            store = FakeStore()
            # Seed legacy v0.1.x subscriptions_v1 & tg_cache_v1
            await store.set("subscriptions_v1", {
                "sub_old": {"id": "sub_old", "title": "旧订阅", "kind": "movie", "created_at": 100}
            })
            await store.set("tg_cache_v1", [
                {"channel": "Ch1", "url": "https://115cdn.com/s/a", "title": "片A"},
                {"channel": "Ch2", "url": "https://115cdn.com/s/b", "title": "片B"},
            ])

            engine = plugin_mod.SubEngine(store, FakeOps())
            subs = await engine.list_subs()
            self.assertEqual(len(subs), 1)
            self.assertEqual(subs[0]["id"], "sub_old")
            self.assertNotIn("subscriptions_v1", store.data)
            self.assertIn("sub_sub_old", store.data)

            tg_all = await engine._load_all_tg_cache()
            self.assertEqual(len(tg_all), 2)
            self.assertNotIn("tg_cache_v1", store.data)
            self.assertIn("tg_ch_ch1", store.data)

            # Stress test: 30 subscriptions with heavy histories must stay well below 64KB per key!
            for i in range(30):
                await engine.save_sub({
                    "id": f"sub_stress_{i}",
                    "title": f"长剧集测试_{i}",
                    "kind": "tv",
                    "tried_urls": [f"https://115cdn.com/s/sw{i:02d}{j:08d}?password=abcd" for j in range(150)],
                    "landed_files": [f"Show.S01E{j:03d}.2160p.REMUX.mkv:4294967296" for j in range(50)],
                    "created_at": i,
                })
            all_subs = await engine.list_subs()
            self.assertEqual(len(all_subs), 31)

        asyncio.run(_run())

    def test_tg_4_level_display_name_scraping_alias_protection_and_test_tg(self) -> None:
        # Level 1: tgme_channel_info_header_title
        h1 = '<div class="tgme_channel_info_header_title"><span dir="auto">🔥 国漫 4K 分享频道</span></div>'
        self.assertEqual(sources.parse_tg_channel_display_name(h1, "guoman4k"), "国漫 4K 分享频道")
        # Level 2: og:title
        h2 = '<meta property="og:title" content="蓝光电影馆">'
        self.assertEqual(sources.parse_tg_channel_display_name(h2, "bluray"), "蓝光电影馆")
        # Level 3: twitter:title
        h3 = '<meta name="twitter:title" content="剧集搬运站">'
        self.assertEqual(sources.parse_tg_channel_display_name(h3, "tvstation"), "剧集搬运站")
        # Level 4: <title> stripping - Telegram
        h4 = '<title>追剧小站 – Telegram</title>'
        self.assertEqual(sources.parse_tg_channel_display_name(h4, "zhuiju"), "追剧小站")
        # Placeholder rejection
        h_bad = '<meta property="og:title" content="Telegram: Contact @invalid">'
        self.assertEqual(sources.parse_tg_channel_display_name(h_bad, "invalid"), "")

        async def _run() -> None:
            def _handler(request: httpx.Request) -> httpx.Response:
                html = """
                <html><head><meta property="og:title" content="自动抓到的中文频道名"></head>
                <body>
                  <div class="tgme_channel_info_header_title"><span dir="auto">自动抓到的中文频道名</span></div>
                  <div data-post="MyCustomCh/501">
                    <div class="tgme_widget_message_text">新片 4K https://115cdn.com/s/sw_mych501</div>
                  </div>
                </body></html>
                """
                return httpx.Response(200, text=html, request=request)

            mock_http = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
            store = FakeStore()
            engine = plugin_mod.SubEngine(store, FakeOps(), http_client=mock_http)
            # Save manual alias via username=alias syntax
            await engine.save_settings(plugin_mod.SettingsUpdateBody(tg_channels=["MyCustomCh=我的手动备注", "AutoCh"]))
            cfg = await engine.get_settings()
            self.assertEqual(cfg.tg_channels, ["MyCustomCh", "AutoCh"])
            self.assertEqual(cfg.tg_channel_aliases, {"MyCustomCh": "我的手动备注"})

            sync_res = await engine.sync_tg_channels(http=mock_http)
            self.assertEqual(sync_res["channel_meta"]["MyCustomCh"]["fetched_title"], "自动抓到的中文频道名")
            # Manual alias must NEVER be overwritten by auto-scrape!
            cfg2 = await engine.get_settings()
            self.assertEqual(cfg2.tg_channel_aliases["MyCustomCh"], "我的手动备注")

            # Test /settings/test-tg endpoint
            async def _fake_tg_client(_cfg):
                return mock_http, False

            engine._tg_client = _fake_tg_client  # type: ignore[assignment]
            app = FastAPI()
            app.include_router(plugin_mod.build_router(engine))
            client = TestClient(app)
            rt = client.post("/settings/test-tg")
            self.assertEqual(rt.status_code, 200)
            self.assertTrue(rt.json()["ok"])
            self.assertEqual(rt.json()["channel_title"], "自动抓到的中文频道名")
            await mock_http.aclose()

        asyncio.run(_run())


class TestV020UiRedLines(unittest.TestCase):
    def test_index_html_respects_all_locked_design_rules(self) -> None:
        html = (PLUGIN_DIR / "web" / "index.html").read_text(encoding="utf-8")
        # 1. Zero <dialog> modals and zero position: fixed floating bars
        self.assertNotIn("<dialog", html.lower())
        self.assertNotIn("position: fixed", html.lower())
        self.assertNotIn("position:fixed", html.lower())
        # 2. Independent bright blue --accent (never bound to --mc-accent)
        self.assertIn("--accent: #3b82f6;", html)
        self.assertNotIn("--accent: var(--mc-accent", html)
        # 3. Fixed "ES01E01" bug via formatEpTag
        self.assertIn("function formatEpTag", html)
        # 4. Inline route preview & pending inbox present
        self.assertIn('id="inboxPanel"', html)
        self.assertIn('id="dockRoutePreview"', html)
        self.assertIn('id="sdRoutePreview"', html)


if __name__ == "__main__":
    unittest.main()


class TestClient115AndCookieCheck(unittest.TestCase):
    """Tests for pure-Cookie Client115 HTTP interactions, safe delete guards, and Cookie expiry handling."""

    def test_safe_delete_and_replace_guards(self) -> None:
        self.assertEqual(
            c115.validate_safe_delete_path("/_mc_staging/sub_123", "/_mc_staging"),
            "/_mc_staging/sub_123",
        )
        with self.assertRaises(c115.Cloud115Error):
            c115.validate_safe_delete_path("/_mc_staging", "/_mc_staging")
        with self.assertRaises(c115.Cloud115Error):
            c115.validate_safe_delete_path("/媒体库/剧集", "/_mc_staging")
        self.assertEqual(
            c115.validate_safe_replace_file_path("/媒体库/剧集/庆余年 (2024)/Season 01/ep1.mkv", "/媒体库/剧集/庆余年 (2024)"),
            "/媒体库/剧集/庆余年 (2024)/Season 01/ep1.mkv",
        )
        with self.assertRaises(c115.Cloud115Error):
            c115.validate_safe_replace_file_path("/媒体库/剧集/其他剧/ep1.mkv", "/媒体库/剧集/庆余年 (2024)")

    def test_client115_check_cookie_and_expired_detection(self) -> None:
        async def run() -> None:
            def handler(request: httpx.Request) -> httpx.Response:
                if "my.115.com" in str(request.url):
                    if "GOOD" in request.headers.get("Cookie", ""):
                        return httpx.Response(200, json={"state": True, "data": {"user_id": 88888, "user_name": "tester"}})
                    return httpx.Response(200, json={"state": False, "errno": 99, "error": "请先登录"})
                if "/files/getid" in str(request.url):
                    if "EXPIRED" in request.headers.get("Cookie", ""):
                        return httpx.Response(200, json={"state": False, "errno": 990001, "error": "登录失效"})
                    return httpx.Response(200, json={"state": True, "id": "556677"})
                return httpx.Response(404)

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as hc:
                cli_ok = c115.Client115("UID=88888_GOOD_1", pace_seconds=0.0, http_client=hc)
                info = await cli_ok.check_cookie()
                self.assertTrue(info.valid)
                self.assertEqual(info.user_id, "88888")
                self.assertEqual(info.user_name, "tester")

                f = await cli_ok.find_file_by_path("/_mc_staging")
                self.assertIsNotNone(f)
                self.assertEqual(f.id, "556677")

                cli_bad = c115.Client115("UID=88888_EXPIRED_1", pace_seconds=0.0, http_client=hc)
                bad_info = await cli_bad.check_cookie()
                self.assertFalse(bad_info.valid)
                with self.assertRaises(c115.CookieExpiredError):
                    await cli_bad.find_file_by_path("/_mc_staging")

        asyncio.run(run())

    def test_poll_all_cookie_expired_circuit_breaker_and_alert_dedup(self) -> None:
        async def run() -> None:
            store = FakeStore()
            ops = FakeOps()
            fake = Fake115Client()
            fake.cookie_expired = True
            events: list[tuple[str, dict[str, Any]]] = []

            async def emit(name: str, payload: dict[str, Any]) -> None:
                events.append((name, payload))

            engine = plugin_mod.SubEngine(store, ops, client_115_factory=lambda _s: fake, emit_event=emit)
            await engine.save_settings(plugin_mod.SettingsUpdateBody(cookie_115="UID=123_EXPIRED"))
            await engine.save_sub({"id": "s1", "title": "庆余年", "kind": "tv", "status": "active", "mode": "search"})

            # First poll: pre-check fails -> circuit breaks, sends 1 error alert
            s1 = await engine.poll_all()
            self.assertTrue(s1.get("cookie_invalid"))
            self.assertEqual(s1["checked"], 0)
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0][0], "sub-115.error")

            # Second poll while still expired: alerted=True -> no duplicate notification!
            s2 = await engine.poll_all()
            self.assertTrue(s2.get("cookie_invalid"))
            self.assertEqual(len(events), 1)

            # Updating cookie resets alerted flag; valid test marks status valid=True
            fake.cookie_expired = False
            await engine.save_settings(plugin_mod.SettingsUpdateBody(cookie_115="UID=123_NEW_VALID"))
            st = await engine.check_and_update_cookie_status(check_staging=True)
            self.assertTrue(st["valid"])
            self.assertFalse(st["alerted"])
            self.assertTrue(st["staging_exists"])

        asyncio.run(run())
