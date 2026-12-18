"""PLUGIN_DATA 分键存储与 MovieClaw 64KB 单键硬上限压测。"""

from __future__ import annotations

import json
import re
from typing import Any, Dict

import pytest

from mc_metatube_library.storage import SplitKeyStorage

HARD_LIMIT_BYTES = 64 * 1024
_SCOPE_RE = re.compile(r"^(global|[a-z_]+:[A-Za-z0-9_.\-]{1,100})$")


class Strict64KStore:
    """严格复刻 MovieClaw `plugin_data.py` 64KB 单键限制与 scope 校验的内存存储。"""

    def __init__(self) -> None:
        self._data: Dict[str, Dict[str, Any]] = {}
        self.max_written_bytes = 0

    def _check(self, scope: str, key: str) -> None:
        if not _SCOPE_RE.match(scope):
            raise ValueError(f"非法 scope: {scope!r}")
        if not key or len(key) > 200:
            raise ValueError(f"非法 key: {key!r}")

    async def get(self, key: str, *, scope: str = "global", default: Any = None) -> Any:
        self._check(scope, key)
        return self._data.get(scope, {}).get(key, default)

    async def set(self, key: str, value: Any, *, scope: str = "global", secret: bool = False) -> None:
        self._check(scope, key)
        raw = json.dumps(value, ensure_ascii=False).encode("utf-8")
        if len(raw) > HARD_LIMIT_BYTES:
            raise ValueError(f"值超过 64 KB 硬上限: {len(raw)} bytes")
        if len(raw) > self.max_written_bytes:
            self.max_written_bytes = len(raw)
        self._data.setdefault(scope, {})[key] = json.loads(raw.decode("utf-8"))

    async def delete(self, key: str, *, scope: str = "global") -> bool:
        self._check(scope, key)
        bucket = self._data.get(scope)
        if bucket and key in bucket:
            del bucket[key]
            return True
        return False

    async def items(self, *, scope: str = "global") -> Dict[str, Any]:
        return dict(self._data.get(scope, {}))


@pytest.mark.asyncio
async def test_split_key_stress_under_64kb() -> None:
    raw_store = Strict64KStore()
    storage = SplitKeyStorage(raw_store)

    # 1. 写入 220 条视频台账（独立分键，远超单键 64KB 总量）
    for i in range(1, 221):
        await storage.save_item(
            10,
            i,
            {
                "mc_item_id": i,
                "filename": f"SSIS-{i:03d}-C.mp4",
                "file_path": f"/media/video/.movieclaw-cloud/1/folder/SSIS-{i:03d}-C.mp4",
                "norm_code": f"SSIS-{i:03d}",
                "status": "ready",
                "work_id": f"SSIS-{i:03d}",
            },
        )
    loaded_items = await storage.list_items(10)
    assert len(loaded_items) == 220

    # 2. 写入带超大 plot 的作品，验证自动裁剪保护不炸 64KB
    huge_work = {
        "work_id": "SSIS-999",
        "code": "SSIS-999",
        "title": "超大简介压测作品",
        "plot": "很长的剧情简介" * 8000,
        "actors": [{"name": f"女优{i}", "thumb": f"https://example.com/{i}.jpg"} for i in range(120)],
        "genres": [f"标签{i}" for i in range(100)],
    }
    await storage.save_work("SSIS-999", huge_work)
    got_work = await storage.get_work("SSIS-999")
    assert got_work is not None
    assert got_work["code"] == "SSIS-999"

    # 3. 写入 2200 条女优别名（总计 > 80KB），验证自动多分片且还原无损
    aliases = {f"旧艺名_{i:04d}": f"标准名_{i % 200:03d}" for i in range(2200)}
    shard_count = await storage.save_actor_aliases(aliases)
    assert shard_count >= 2
    restored = await storage.get_actor_aliases()
    assert len(restored) == 2200
    assert restored["旧艺名_0123"] == "标准名_123"

    # 4. 写入 120 条运行日志，验证截断在安全上限内
    for i in range(120):
        await storage.append_log("info", f"第 {i} 条刮削日志 " + ("x" * 120), library_id=10)
    logs = await storage.get_logs()
    assert len(logs) <= 80

    # 5. 全程没有任何单键接近 64KB
    assert raw_store.max_written_bytes < 48 * 1024
