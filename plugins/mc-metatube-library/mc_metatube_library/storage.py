"""PLUGIN_DATA 分键存储管理器（规避 MovieClaw `plugin_data.py` 64KB 单键硬上限）。

分键策略：
- scope="global"          : settings_v1 (secret=True), run_logs_v1 (<=32KB), last_jobs_v1 (<=16KB)
- scope="libcfg:all"      : cfg_<mc_library_id>（每库独立配置）
- scope="lib:<lib_id>"    : item_<mc_item_id>（每条目独立键，单键 ~1-2KB）
- scope="work:all"        : w_<safe_work_id>（每作品独立键，硬裁 <=36KB）
- scope="attempt:all"     : a_<safe_norm_code>（失败/歧义冷却记录，硬裁 <=24KB）
- scope="alias:all"       : shard_<idx>（女优别名表按字节自动分片，每片 <=32KB）

任何写入均在落盘前执行 UTF-8 JSON 字节大小检查，绝不触发 MovieClaw 64KB 异常。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

MAX_VALUE_BYTES = 48 * 1024  # 远低于 MovieClaw 64KB 硬上限
MAX_ITEM_SHARD_BYTES = 40 * 1024  # 每片至多 25 条，远低于 48KB 安全上限
ITEMS_PER_SHARD = 25
MAX_LOG_BYTES = 32 * 1024
MAX_JOB_BYTES = 16 * 1024
MAX_WORK_BYTES = 36 * 1024
MAX_ATTEMPT_BYTES = 24 * 1024
MAX_ALIAS_SHARD_BYTES = 32 * 1024
MAX_LOGS = 80
MAX_JOBS = 20

SCOPE_GLOBAL = "global"
SCOPE_LIBCFG = "libcfg:all"
SCOPE_WORKS = "work:all"
SCOPE_ATTEMPTS = "attempt:all"
SCOPE_ALIASES = "alias:all"
SCOPE_ACTORS = "actor:all"

KEY_SETTINGS = "settings_v1"
KEY_LOGS = "run_logs_v1"
KEY_JOBS = "last_jobs_v1"
KEY_GFRIENDS_META = "gfriends_meta_v1"
KEY_MAPPING_META = "mapping_meta_v1"


def _json_size(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))


def _safe_key(prefix: str, raw: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9_.\-]", "_", str(raw or "").strip())
    if not clean or len(clean) > 120:
        digest = hashlib.sha1(str(raw or "").encode("utf-8")).hexdigest()[:16]
        clean = f"{clean[:80]}_{digest}" if clean else digest
    return f"{prefix}{clean}"[:190]


def lib_scope(mc_library_id: int) -> str:
    return f"lib:{int(mc_library_id)}"


def item_shard_key(mc_item_id: int) -> str:
    return f"ishard_{int(mc_item_id) // ITEMS_PER_SHARD:04d}"


def _trim_work(work: Dict[str, Any]) -> Dict[str, Any]:
    data = dict(work)
    if _json_size(data) <= MAX_WORK_BYTES:
        return data
    # 优先压缩 plot、actors、genres、preview_images
    if isinstance(data.get("preview_images"), list):
        data["preview_images"] = data["preview_images"][:6]
    if isinstance(data.get("plot"), str) and len(data["plot"]) > 1500:
        data["plot"] = data["plot"][:1500] + "…"
    if isinstance(data.get("actors"), list) and len(data["actors"]) > 40:
        data["actors"] = data["actors"][:40]
    if isinstance(data.get("genres"), list) and len(data["genres"]) > 40:
        data["genres"] = data["genres"][:40]
    if _json_size(data) <= MAX_WORK_BYTES:
        return data
    if isinstance(data.get("plot"), str):
        data["plot"] = data["plot"][:400] + "…"
    if isinstance(data.get("actors"), list):
        data["actors"] = data["actors"][:15]
    return data


def _trim_attempt(attempt: Dict[str, Any]) -> Dict[str, Any]:
    data = dict(attempt)
    if isinstance(data.get("candidates"), list):
        trimmed_cands = []
        for c in data["candidates"][:10]:
            if isinstance(c, dict):
                trimmed_cands.append(
                    {
                        "id": str(c.get("id") or "")[:120],
                        "number": str(c.get("number") or "")[:80],
                        "title": str(c.get("title") or "")[:200],
                        "provider": str(c.get("provider") or "")[:60],
                        "thumb_url": str(c.get("thumb_url") or "")[:300],
                        "release_date": str(c.get("release_date") or "")[:40],
                    }
                )
        data["candidates"] = trimmed_cands
    if isinstance(data.get("error_message"), str) and len(data["error_message"]) > 500:
        data["error_message"] = data["error_message"][:500]
    while _json_size(data) > MAX_ATTEMPT_BYTES and isinstance(data.get("candidates"), list) and data["candidates"]:
        data["candidates"].pop()
    return data


class SplitKeyStorage:
    """面向 `mc-metatube-library` 的分键存储门面。"""

    def __init__(self, store: Any) -> None:
        self._store = store
        self.on_wall_change: Optional[Callable[[], None]] = None
        self.on_wall_patch: Optional[Callable[..., None]] = None
        self._locks: Dict[tuple[str, str], asyncio.Lock] = {}

    def _lock(self, scope: str, key: str) -> asyncio.Lock:
        lock_key = (scope, key)
        lock = self._locks.get(lock_key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[lock_key] = lock
        return lock

    async def _set_checked(
        self,
        key: str,
        value: Any,
        *,
        scope: str = SCOPE_GLOBAL,
        secret: bool = False,
        max_bytes: int = MAX_VALUE_BYTES,
    ) -> None:
        size = _json_size(value)
        if size > max_bytes:
            raise ValueError(f"键 {scope}/{key} 超过分键安全上限（{size} > {max_bytes} bytes）")
        await self._store.set(key, value, scope=scope, secret=secret)

    def _emit_patch(self, kind: str, *args: Any) -> None:
        if self.on_wall_patch is not None:
            self.on_wall_patch(kind, *args)
        elif self.on_wall_change is not None:
            self.on_wall_change()

    async def _delete(self, key: str, *, scope: str) -> bool:
        deleted = await self._store.delete(key, scope=scope)
        return bool(deleted)

    # ---- Settings (encrypted) ----
    async def get_settings_raw(self) -> Dict[str, Any]:
        val = await self._store.get(KEY_SETTINGS, scope=SCOPE_GLOBAL, default={})
        return dict(val) if isinstance(val, dict) else {}

    async def save_settings_raw(self, data: Dict[str, Any]) -> None:
        await self._set_checked(KEY_SETTINGS, data, scope=SCOPE_GLOBAL, secret=True)
        self._emit_patch("settings", dict(data))

    # ---- Bound Libraries ----
    async def list_library_configs(self) -> Dict[int, Dict[str, Any]]:
        raw = await self._store.items(scope=SCOPE_LIBCFG)
        out: Dict[int, Dict[str, Any]] = {}
        for k, v in (raw or {}).items():
            if not isinstance(v, dict):
                continue
            lid = v.get("mc_library_id")
            if lid is None and k.startswith("cfg_"):
                try:
                    lid = int(k[4:])
                except ValueError:
                    continue
            if lid is not None:
                out[int(lid)] = dict(v)
        return out

    async def get_library_config(self, mc_library_id: int) -> Optional[Dict[str, Any]]:
        val = await self._store.get(f"cfg_{int(mc_library_id)}", scope=SCOPE_LIBCFG, default=None)
        return dict(val) if isinstance(val, dict) else None

    async def save_library_config(self, mc_library_id: int, cfg: Dict[str, Any]) -> None:
        key = f"cfg_{int(mc_library_id)}"
        async with self._lock(SCOPE_LIBCFG, key):
            payload = dict(cfg)
            payload["mc_library_id"] = int(mc_library_id)
            await self._set_checked(key, payload, scope=SCOPE_LIBCFG)
            self._emit_patch("lib_cfg", int(mc_library_id), payload)

    async def delete_library_config(self, mc_library_id: int) -> bool:
        key = f"cfg_{int(mc_library_id)}"
        async with self._lock(SCOPE_LIBCFG, key):
            deleted = bool(await self._delete(key, scope=SCOPE_LIBCFG))
            if deleted:
                self._emit_patch("lib_cfg", int(mc_library_id), None)
            return deleted

    # ---- Library Items (bucketed shards + legacy item_* read compatibility) ----
    async def list_items(self, mc_library_id: int) -> Dict[int, Dict[str, Any]]:
        raw = await self._store.items(scope=lib_scope(mc_library_id))
        out: Dict[int, Dict[str, Any]] = {}
        # 1. 先加载兼容旧版的单条键 item_*
        for k, v in (raw or {}).items():
            if not k.startswith("item_") or not isinstance(v, dict):
                continue
            iid = v.get("mc_item_id")
            if iid is None:
                try:
                    iid = int(k[5:])
                except ValueError:
                    continue
            out[int(iid)] = dict(v)
        # 2. 再覆盖新版分片键 ishard_*（分片数据优先）
        for k, v in (raw or {}).items():
            if not k.startswith("ishard_") or not isinstance(v, dict):
                continue
            for raw_iid, entry in v.items():
                if not isinstance(entry, dict):
                    continue
                iid = entry.get("mc_item_id")
                if iid is None:
                    try:
                        iid = int(raw_iid)
                    except ValueError:
                        continue
                out[int(iid)] = dict(entry)
        return out

    async def list_items_multi(self, mc_library_ids: Iterable[int]) -> Dict[int, Dict[int, Dict[str, Any]]]:
        """并发批量加载多个媒体库的条目台账，避免串行 IPC 叠加延迟。"""
        lids = sorted({int(lid) for lid in mc_library_ids})
        if not lids:
            return {}
        results = await asyncio.gather(*(self.list_items(lid) for lid in lids))
        return {lid: items for lid, items in zip(lids, results)}

    async def get_item(self, mc_library_id: int, mc_item_id: int) -> Optional[Dict[str, Any]]:
        scope = lib_scope(mc_library_id)
        iid = int(mc_item_id)
        shard = await self._store.get(item_shard_key(iid), scope=scope, default=None)
        if isinstance(shard, dict):
            hit = shard.get(str(iid))
            if isinstance(hit, dict):
                return dict(hit)
        val = await self._store.get(f"item_{iid}", scope=scope, default=None)
        return dict(val) if isinstance(val, dict) else None

    async def save_items_batch(self, mc_library_id: int, items: Sequence[Dict[str, Any]]) -> int:
        """按分片聚合批量写盘（每片仅读写 1 次 IPC，并由按分片 asyncio.Lock 保护防并发竞态）。"""
        if not items:
            return 0
        scope = lib_scope(mc_library_id)
        by_shard: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for item in items:
            if not isinstance(item, dict) or item.get("mc_item_id") is None:
                continue
            iid = int(item["mc_item_id"])
            payload = dict(item)
            payload["mc_library_id"] = int(mc_library_id)
            payload["mc_item_id"] = iid
            skey = item_shard_key(iid)
            by_shard.setdefault(skey, {})[str(iid)] = payload

        if not by_shard:
            return 0

        async def _flush_shard(skey: str, updates: Dict[str, Dict[str, Any]]) -> int:
            async with self._lock(scope, skey):
                cur = await self._store.get(skey, scope=scope, default=None)
                shard: Dict[str, Dict[str, Any]] = dict(cur) if isinstance(cur, dict) else {}
                overflow: List[tuple[str, Dict[str, Any]]] = []
                for sid, payload in updates.items():
                    candidate = dict(shard)
                    candidate[sid] = payload
                    if _json_size(candidate) <= MAX_ITEM_SHARD_BYTES:
                        shard = candidate
                    else:
                        # 极端超长错误/路径时安全溢出到单条键，绝不触碰 64KB 硬上限
                        shard.pop(sid, None)
                        overflow.append((sid, payload))
                if shard:
                    await self._set_checked(skey, shard, scope=scope)
                for sid, payload in overflow:
                    await self._set_checked(f"item_{sid}", payload, scope=scope)
                return len(updates)

        counts = await asyncio.gather(*(_flush_shard(skey, upd) for skey, upd in by_shard.items()))
        written_items = [
            payload for upd in by_shard.values() for payload in upd.values()
        ]
        if written_items:
            self._emit_patch("items", int(mc_library_id), written_items)
        return sum(counts)

    async def save_item(self, mc_library_id: int, mc_item_id: int, item: Dict[str, Any]) -> None:
        payload = dict(item)
        payload["mc_library_id"] = int(mc_library_id)
        payload["mc_item_id"] = int(mc_item_id)
        await self.save_items_batch(mc_library_id, [payload])

    async def delete_item(self, mc_library_id: int, mc_item_id: int) -> bool:
        scope = lib_scope(mc_library_id)
        iid = int(mc_item_id)
        skey = item_shard_key(iid)
        removed = False
        async with self._lock(scope, skey):
            cur = await self._store.get(skey, scope=scope, default=None)
            if isinstance(cur, dict) and str(iid) in cur:
                shard = dict(cur)
                shard.pop(str(iid), None)
                if shard:
                    await self._set_checked(skey, shard, scope=scope)
                else:
                    await self._delete(skey, scope=scope)
                removed = True
            if await self._delete(f"item_{iid}", scope=scope):
                removed = True
        if removed:
            self._emit_patch("items_delete", int(mc_library_id), [iid])
        return removed

    async def clear_library_items(self, mc_library_id: int) -> int:
        scope = lib_scope(mc_library_id)
        raw = await self._store.items(scope=scope)
        if not raw:
            return 0
        item_ids: set[int] = set()
        for k, v in raw.items():
            if k.startswith("ishard_") and isinstance(v, dict):
                for sid in v.keys():
                    try:
                        item_ids.add(int(sid))
                    except ValueError:
                        pass
            elif k.startswith("item_"):
                try:
                    item_ids.add(int(k[5:]))
                except ValueError:
                    pass
            await self._delete(k, scope=scope)
        self._emit_patch("items_clear", int(mc_library_id))
        return len(item_ids)

    # ---- Works (per-work split key inside work:all) ----
    async def list_works(self) -> Dict[str, Dict[str, Any]]:
        raw = await self._store.items(scope=SCOPE_WORKS)
        out: Dict[str, Dict[str, Any]] = {}
        for _, v in (raw or {}).items():
            if isinstance(v, dict) and v.get("work_id"):
                out[str(v["work_id"])] = dict(v)
        return out

    async def get_work(self, work_id: str) -> Optional[Dict[str, Any]]:
        val = await self._store.get(_safe_key("w_", work_id), scope=SCOPE_WORKS, default=None)
        return dict(val) if isinstance(val, dict) else None

    async def save_work(self, work_id: str, work: Dict[str, Any]) -> None:
        key = _safe_key("w_", work_id)
        async with self._lock(SCOPE_WORKS, key):
            payload = _trim_work(work)
            payload["work_id"] = work_id
            await self._set_checked(
                key, payload, scope=SCOPE_WORKS, max_bytes=MAX_WORK_BYTES
            )
            self._emit_patch("work", work_id, payload)

    async def delete_work(self, work_id: str) -> bool:
        key = _safe_key("w_", work_id)
        async with self._lock(SCOPE_WORKS, key):
            deleted = bool(await self._delete(key, scope=SCOPE_WORKS))
            if deleted:
                self._emit_patch("work", work_id, None)
            return deleted

    # ---- Scrape Attempts / Cooldown / Ambiguous Candidates ----
    async def list_attempts(self) -> Dict[str, Dict[str, Any]]:
        raw = await self._store.items(scope=SCOPE_ATTEMPTS)
        out: Dict[str, Dict[str, Any]] = {}
        for _, v in (raw or {}).items():
            if isinstance(v, dict) and v.get("norm_code"):
                out[str(v["norm_code"])] = dict(v)
        return out

    async def get_attempt(self, norm_code: str) -> Optional[Dict[str, Any]]:
        val = await self._store.get(
            _safe_key("a_", norm_code.upper()), scope=SCOPE_ATTEMPTS, default=None
        )
        return dict(val) if isinstance(val, dict) else None

    async def save_attempt(self, norm_code: str, attempt: Dict[str, Any]) -> None:
        key = _safe_key("a_", norm_code.upper())
        async with self._lock(SCOPE_ATTEMPTS, key):
            payload = _trim_attempt(attempt)
            payload["norm_code"] = norm_code.upper()
            await self._set_checked(
                key,
                payload,
                scope=SCOPE_ATTEMPTS,
                max_bytes=MAX_ATTEMPT_BYTES,
            )

    async def delete_attempt(self, norm_code: str) -> bool:
        key = _safe_key("a_", norm_code.upper())
        async with self._lock(SCOPE_ATTEMPTS, key):
            return bool(await self._delete(key, scope=SCOPE_ATTEMPTS))

    # ---- Actor Aliases (auto-sharded <= 32KB per shard) ----
    async def get_actor_aliases(self) -> Dict[str, str]:
        raw = await self._store.items(scope=SCOPE_ALIASES)
        merged: Dict[str, str] = {}
        for k in sorted((raw or {}).keys()):
            shard = raw[k]
            if isinstance(shard, dict):
                for alias, canonical in shard.items():
                    a = str(alias).strip()
                    c = str(canonical).strip()
                    if a and c:
                        merged[a] = c
        return merged

    async def save_actor_aliases(self, aliases: Dict[str, str]) -> int:
        async with self._lock(SCOPE_ALIASES, "_all"):
            clean: Dict[str, str] = {}
            for k, v in (aliases or {}).items():
                a = str(k).strip()
                c = str(v).strip()
                if a and c and a != c:
                    clean[a] = c

            shards: List[Dict[str, str]] = []
            current: Dict[str, str] = {}
            for a, c in sorted(clean.items()):
                candidate = dict(current)
                candidate[a] = c
                if current and _json_size(candidate) > MAX_ALIAS_SHARD_BYTES:
                    shards.append(current)
                    current = {a: c}
                else:
                    current = candidate
            if current or not shards:
                shards.append(current)

            existing = await self._store.items(scope=SCOPE_ALIASES)
            new_keys = set()
            for idx, shard in enumerate(shards):
                skey = f"shard_{idx:03d}"
                new_keys.add(skey)
                await self._set_checked(
                    skey, shard, scope=SCOPE_ALIASES, max_bytes=MAX_ALIAS_SHARD_BYTES + 2048
                )
            for old_key in list((existing or {}).keys()):
                if old_key not in new_keys:
                    await self._delete(old_key, scope=SCOPE_ALIASES)
            self._emit_patch("aliases", clean)
            return len(shards)

    # ---- Actor Avatar Metadata / Cooldown (16 hex buckets in actor:all) ----
    async def get_actor_meta(self, actor_key: str) -> Optional[Dict[str, Any]]:
        akey = (actor_key or "").strip()
        if not akey:
            return None
        skey = f"ashard_{akey[0]}"
        shard = await self._store.get(skey, scope=SCOPE_ACTORS, default=None)
        if isinstance(shard, dict) and isinstance(shard.get(akey), dict):
            return dict(shard[akey])
        return None

    async def save_actor_meta(self, actor_key: str, meta: Dict[str, Any]) -> None:
        akey = (actor_key or "").strip()
        if not akey:
            return
        skey = f"ashard_{akey[0]}"
        async with self._lock(SCOPE_ACTORS, skey):
            cur = await self._store.get(skey, scope=SCOPE_ACTORS, default=None)
            shard: Dict[str, Any] = dict(cur) if isinstance(cur, dict) else {}
            shard[akey] = {
                "name": str(meta.get("name") or "")[:80],
                "status": str(meta.get("status") or "ok"),
                "thumb_url": str(meta.get("thumb_url") or "")[:360],
                "source": str(meta.get("source") or "")[:24],
                "updated_at": int(meta.get("updated_at") or time.time()),
                "next_retry_at": int(meta.get("next_retry_at") or 0),
            }
            await self._set_checked(skey, shard, scope=SCOPE_ACTORS, max_bytes=MAX_ITEM_SHARD_BYTES)

    # ---- Gfriends Filetree Cache Metadata ----
    async def get_gfriends_meta(self) -> Dict[str, Any]:
        val = await self._store.get(KEY_GFRIENDS_META, scope=SCOPE_GLOBAL, default={})
        return dict(val) if isinstance(val, dict) else {}

    async def save_gfriends_meta(self, meta: Dict[str, Any]) -> None:
        async with self._lock(SCOPE_GLOBAL, KEY_GFRIENDS_META):
            payload = {
                "base_url": str(meta.get("base_url") or "")[:300],
                "etag": str(meta.get("etag") or "")[:200],
                "fetched_at": int(meta.get("fetched_at") or time.time()),
                "entry_count": int(meta.get("entry_count") or 0),
            }
            await self._set_checked(KEY_GFRIENDS_META, payload, scope=SCOPE_GLOBAL, max_bytes=2048)

    # ---- Remote Mapping Cache Metadata ----
    async def get_mapping_meta(self, kind: str) -> Dict[str, Any]:
        val = await self._store.get(KEY_MAPPING_META, scope=SCOPE_GLOBAL, default={})
        if isinstance(val, dict) and isinstance(val.get(kind), dict):
            return dict(val[kind])
        return {}

    async def save_mapping_meta(self, kind: str, meta: Dict[str, Any]) -> None:
        async with self._lock(SCOPE_GLOBAL, KEY_MAPPING_META):
            cur = await self._store.get(KEY_MAPPING_META, scope=SCOPE_GLOBAL, default={})
            all_meta: Dict[str, Any] = dict(cur) if isinstance(cur, dict) else {}
            all_meta[str(kind)] = {
                "url": str(meta.get("url") or "")[:400],
                "etag": str(meta.get("etag") or "")[:200],
                "fetched_at": int(meta.get("fetched_at") or time.time()),
                "entry_count": int(meta.get("entry_count") or 0),
            }
            await self._set_checked(KEY_MAPPING_META, all_meta, scope=SCOPE_GLOBAL, max_bytes=4096)

    # ---- Run Logs ----
    async def get_logs(self) -> List[Dict[str, Any]]:
        val = await self._store.get(KEY_LOGS, scope=SCOPE_GLOBAL, default=[])
        return list(val) if isinstance(val, list) else []

    async def append_log(self, level: str, message: str, *, library_id: Optional[int] = None) -> None:
        async with self._lock(SCOPE_GLOBAL, KEY_LOGS):
            logs = await self.get_logs()
            logs.insert(
                0,
                {
                    "ts": int(time.time()),
                    "level": level,
                    "library_id": library_id,
                    "message": str(message)[:400],
                },
            )
            logs = logs[:MAX_LOGS]
            while logs and _json_size(logs) > MAX_LOG_BYTES:
                logs.pop()
            await self._set_checked(KEY_LOGS, logs, scope=SCOPE_GLOBAL, max_bytes=MAX_LOG_BYTES)

    # ---- Job Summaries ----
    async def get_jobs(self) -> List[Dict[str, Any]]:
        val = await self._store.get(KEY_JOBS, scope=SCOPE_GLOBAL, default=[])
        return list(val) if isinstance(val, list) else []

    async def upsert_job_summary(self, summary: Dict[str, Any]) -> None:
        async with self._lock(SCOPE_GLOBAL, KEY_JOBS):
            jobs = await self.get_jobs()
            jid = str(summary.get("job_id") or "")
            jobs = [j for j in jobs if str(j.get("job_id") or "") != jid]
            jobs.insert(0, dict(summary))
            jobs = jobs[:MAX_JOBS]
            while jobs and _json_size(jobs) > MAX_JOB_BYTES:
                jobs.pop()
            await self._set_checked(KEY_JOBS, jobs, scope=SCOPE_GLOBAL, max_bytes=MAX_JOB_BYTES)
