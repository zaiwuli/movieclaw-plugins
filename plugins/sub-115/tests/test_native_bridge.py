"""Unit tests for sub-115 native MovieClaw site + 115 downloader bridge."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import native_bridge as nb


def test_bencode_roundtrip():
    sample = {
        b"comment": b"hello",
        b"count": 42,
        b"list": [b"a", 1, {b"k": b"v"}],
    }
    encoded = nb.bencode(sample)
    assert nb.bdecode(encoded) == sample


def test_download_url_roundtrip():
    payload = {
        "url": "https://115cdn.com/s/sw3abc123?password=xy12",
        "password": "xy12",
        "title": "沙丘2 2024 4K REMUX",
        "link_type": "115",
    }
    dl_url = nb.encode_download_url(payload)
    assert dl_url.startswith("https://sub-115.local/dl?p=")
    assert nb.decode_download_url(dl_url) == payload


def test_virtual_torrent_roundtrip_and_hash():
    payload = {
        "url": "https://115cdn.com/s/sw3abc123",
        "password": "abcd",
        "title": "三体 S01 2160p",
        "link_type": "115",
    }
    raw = nb.build_virtual_torrent(payload)
    parsed = nb.parse_virtual_torrent(raw)
    assert parsed is not None
    assert parsed["url"] == payload["url"]
    assert parsed["password"] == "abcd"
    assert parsed["title"] == payload["title"]
    h = nb.compute_virtual_info_hash(raw)
    assert len(h) == 40
    assert h == nb.compute_virtual_info_hash(raw)


def test_build_torrent_list_item():
    item = nb._build_torrent_list_item(
        {
            "source": "pansou",
            "channel": "",
            "link_type": "115",
            "url": "https://115cdn.com/s/test123",
            "password": "9999",
            "title": "黑神话 4K HDR",
            "specs": ["4K", "HDR"],
        },
        lambda **kw: SimpleNamespace(**kw),
    )
    assert item.title == "黑神话 4K HDR"
    assert "PanSou · 115分享" in item.subtitle
    assert "提取码:9999" in item.subtitle
    assert item.seeders == 1
    assert item.free is True
    assert nb.decode_download_url(item.download_url)["url"] == "https://115cdn.com/s/test123"


def test_background_deliver_invokes_engine():
    calls = []

    class FakeEngine:
        async def deliver_text(self, body):
            calls.append(body)
            return {"status": "delivered"}

    async def _run():
        await nb._run_deliver_background(
            FakeEngine(),
            lambda **kw: SimpleNamespace(**kw),
            url="https://115cdn.com/s/demo",
            password="1234",
            title="测试片名",
        )

    asyncio.run(_run())
    assert len(calls) == 1
    assert "https://115cdn.com/s/demo" in calls[0].text
    assert "提取码: 1234" in calls[0].text
    assert calls[0].title == "测试片名"
    assert calls[0].mode == "oneshot"


def test_spawn_deliver_dedupes_inflight():
    calls = []

    class SlowEngine:
        async def deliver_text(self, body):
            calls.append(body)
            await asyncio.sleep(0.05)
            return {"status": "delivered"}

    async def _run():
        first = nb._spawn_deliver(
            SlowEngine(),
            lambda **kw: SimpleNamespace(**kw),
            url="https://115cdn.com/s/dup",
            password="",
            title="防抖测试",
            dedupe_key="hash_dup_1",
        )
        second = nb._spawn_deliver(
            SlowEngine(),
            lambda **kw: SimpleNamespace(**kw),
            url="https://115cdn.com/s/dup",
            password="",
            title="防抖测试",
            dedupe_key="hash_dup_1",
        )
        assert first is True
        assert second is False
        await asyncio.gather(*list(nb._BG_TASKS))
        assert "hash_dup_1" not in nb._INFLIGHT_HASHES

    asyncio.run(_run())
    assert len(calls) == 1
