"""Unit tests for sub-115 resilience module (TG 429 cooldown + 115 dir pruning)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import resilience as rs


def test_is_excluded_dir_matches_extras_without_false_positives():
    for bad in ("Extras", "[Extras]", "Featurettes", "SP", "SPs", "Bonus", "Trailers", "NCOP", "特典", "【花絮】", "幕后花絮"):
        assert rs.is_excluded_dir(bad), f"expected excluded: {bad}"
    for good in ("Season 01", "Spy x Family", "Special Ops Lioness", "Sample Movie 2024", "S01", "正片"):
        assert not rs.is_excluded_dir(good), f"unexpectedly excluded: {good}"


def test_tg_429_cooldown_falls_back_to_cache():
    rs.reset_tg_channel_state()
    calls = {"n": 0}

    async def fake_fetch(client, channel, *, keyword="", after_msg_id=0, retries=2):
        calls["n"] += 1
        if calls["n"] == 1:
            return (
                [SimpleNamespace(title="三体 4K", url="https://115cdn.com/s/abc")],
                100,
                "测试频道",
            )
        req = httpx.Request("GET", "https://t.me/s/demo")
        resp = httpx.Response(429, request=req)
        raise httpx.HTTPStatusError("rate limited", request=req, response=resp)

    wrapped = rs.wrap_fetch_tg_channel(fake_fetch)

    async def _run():
        c1, m1, d1 = await wrapped(None, "@demo")
        assert len(c1) == 1 and m1 == 100 and d1 == "测试频道"
        # Second call hits 429 -> enters cooldown and falls back to cached items
        c2, m2, d2 = await wrapped(None, "@demo", keyword="三体")
        assert len(c2) == 1 and m2 == 100 and d2 == "测试频道"
        assert rs.get_tg_channel_state("demo")["status"] == "rate_limited"
        # Third call during cooldown -> does NOT hit upstream network at all
        c3, _, _ = await wrapped(None, "@demo", keyword="三体")
        assert len(c3) == 1
        assert calls["n"] == 2

    asyncio.run(_run())
