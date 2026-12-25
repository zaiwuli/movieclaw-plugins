"""Telegram channel metadata, cache migration and search."""
import asyncio
import time
import httpx
from typing import Any, Dict, List, Optional
from providers import current_attempt, Client, ProviderError, safe_error
from yunpan_sources import fetch_tg_channel_with_meta
from .models import (
    KEY_TG_CURSORS, KEY_TG_CACHE_LEGACY, KEY_TG_CACHE_INDEX, KEY_TG_META, KEY_TG_CHANNEL_META,
    TG_TITLE_TTL_SECONDS, _tg_ch_key, PluginSettings, _trim_tg_cache,
)


class ChannelsMixin:
    # ------------------------------------------------------------------
    # Split-key TG Cache Storage + 4-level Channel Display Name Scraping
    # ------------------------------------------------------------------

    async def _ensure_tg_cache_migrated(self) -> List[str]:
        idx = await self.store.get(KEY_TG_CACHE_INDEX, default=None)
        if isinstance(idx, list):
            return [str(c) for c in idx if c]
        legacy = await self.store.get(KEY_TG_CACHE_LEGACY, default=None)
        if isinstance(legacy, list) and legacy:
            by_ch: Dict[str, List[Dict[str, Any]]] = {}
            for it in legacy:
                if isinstance(it, dict):
                    ch = str(it.get("channel") or "unknown")
                    by_ch.setdefault(ch, []).append(it)
            chs = list(by_ch.keys())
            for ch, rows in by_ch.items():
                await self.store.set(_tg_ch_key(ch), _trim_tg_cache(rows, max_bytes=44000, max_items=120), secret=False)
            await self.store.set(KEY_TG_CACHE_INDEX, chs, secret=False)
            await self._store_delete(KEY_TG_CACHE_LEGACY)
            return chs
        await self.store.set(KEY_TG_CACHE_INDEX, [], secret=False)
        return []

    async def _load_all_tg_cache(self, *, readonly=False) -> List[Dict[str, Any]]:
        if readonly:
            chs = await self.store.get(KEY_TG_CACHE_INDEX, default=None)
            if not isinstance(chs, list):
                return await self.store.get(KEY_TG_CACHE_LEGACY, default=[]) or []
        else:
            chs = await self._ensure_tg_cache_migrated()
        merged: List[Dict[str, Any]] = []
        for ch in chs:
            rows = await self.store.get(_tg_ch_key(ch), default=[]) or []
            if isinstance(rows, list):
                merged.extend(it for it in rows if isinstance(it, dict))
        merged.sort(key=lambda x: x.get("synced_at", 0), reverse=True)
        return merged

    async def _tg_client(self, cfg: PluginSettings) -> tuple[httpx.AsyncClient, bool]:
        if cfg.tg_proxy and cfg.tg_proxy.strip():
            try:
                client = httpx.AsyncClient(proxy=cfg.tg_proxy.strip(), timeout=25.0, follow_redirects=True, trust_env=False)
            except (ValueError, ImportError, httpx.InvalidURL):
                raise ProviderError("TG 代理配置无效，请检查代理地址与协议") from None
            return client, True
        return await self._http()

    async def sync_tg_channels(self, *, http=None, settings=None):
        if current_attempt.get() is not None:
            return await self._sync_tg_channels(http=http, settings=settings)
        async with self.circuits['tg'].search():
            return await self._sync_tg_channels(http=http, settings=settings)

    async def _sync_tg_channels(
        self,
        *,
        http: Optional[httpx.AsyncClient] = None,
        settings: Optional[PluginSettings] = None,
    ) -> Dict[str, Any]:
        """Incrementally pull configured TG public channels into per-channel PLUGIN_DATA keys
        and auto-cache 4-level channel display names without overwriting user aliases."""
        cfg = settings or await self.get_settings()
        channels = cfg.tg_channels or []
        if not channels:
            return {"synced_channels": 0, "added": 0, "total": 0, "errors": []}

        client = http
        own_client = False
        if client is None:
            client, own_client = await self._tg_client(cfg)

        try:
            await self._ensure_tg_cache_migrated()
            cursors = await self.store.get(KEY_TG_CURSORS, default={}) or {}
            ch_meta = await self.store.get(KEY_TG_CHANNEL_META, default={}) or {}
            if not isinstance(ch_meta, dict):
                ch_meta = {}
            prev_meta = await self.store.get(KEY_TG_META, default=None) or {}
            now = int(time.time())
            errors: List[Dict[str, str]] = []
            added_total = 0

            sem = asyncio.Semaphore(4)

            async def _pull_one(ch: str):
                existing = await self.store.get(_tg_ch_key(ch), default=[]) or []
                if not isinstance(existing, list):
                    existing = []
                need_img_backfill = (
                    bool(existing)
                    and not prev_meta.get("img_v1")
                    and not any(it.get("image_url") for it in existing if isinstance(it, dict))
                )
                last_id = 0 if need_img_backfill else int(cursors.get(ch) or 0)
                async with sem:
                    try:
                        cands, new_id, display_name = await fetch_tg_channel_with_meta(
                            Client(self, client, cfg), ch, after_msg_id=last_id, retries=1
                        )
                        return ch, existing, new_id, cands, display_name, None
                    except Exception as exc:
                        self.log.warning("同步 TG 频道失败，%s", safe_error(exc))
                        return ch, existing, last_id, [], "", safe_error(exc)

            results = await asyncio.gather(*(_pull_one(ch) for ch in channels))
            cached_index = set(await self._ensure_tg_cache_migrated())
            total_items = 0

            for ch, existing, new_id, cands, display_name, err in results:
                prev_ch_info = ch_meta.get(ch) if isinstance(ch_meta.get(ch), dict) else {}
                if err:
                    errors.append({"channel": ch, "error": err})
                    ch_meta[ch] = {
                        "fetched_title": prev_ch_info.get("fetched_title", ""),
                        "fetched_at": prev_ch_info.get("fetched_at", 0),
                        "status": "error",
                        "error": err[:120],
                    }
                    total_items += len(existing)
                    continue

                if display_name:
                    ch_meta[ch] = {
                        "fetched_title": display_name,
                        "fetched_at": now,
                        "status": "ok",
                        "error": "",
                    }
                else:
                    # Keep fresh cached title within TTL if page didn't expose header on ?after=
                    prev_title = prev_ch_info.get("fetched_title", "")
                    prev_ts = int(prev_ch_info.get("fetched_at") or 0)
                    keep_title = prev_title if (prev_title and (now - prev_ts) < TG_TITLE_TTL_SECONDS) else ""
                    ch_meta[ch] = {
                        "fetched_title": keep_title,
                        "fetched_at": prev_ts if keep_title else now,
                        "status": "ok",
                        "error": "",
                    }

                prev_cursor = int(cursors.get(ch) or 0)
                if new_id > prev_cursor:
                    cursors[ch] = new_id

                existing_by_url = {it.get("url"): it for it in existing if isinstance(it, dict) and it.get("url")}
                new_entries: List[Dict[str, Any]] = []
                for c in reversed(cands):
                    if not c.url:
                        continue
                    if c.url in existing_by_url:
                        if c.image_url and not existing_by_url[c.url].get("image_url"):
                            existing_by_url[c.url]["image_url"] = c.image_url
                        continue
                    entry = {
                        "link_type": c.link_type,
                        "url": c.url,
                        "password": c.password,
                        "title": c.title[:100],
                        "source": c.source,
                        "channel": ch,
                        "synced_at": now,
                    }
                    if c.image_url:
                        entry["image_url"] = c.image_url
                    existing_by_url[c.url] = entry
                    new_entries.append(entry)

                merged_ch = _trim_tg_cache(new_entries + existing, max_bytes=44000, max_items=120)
                await self.store.set(_tg_ch_key(ch), merged_ch, secret=False)
                cached_index.add(ch)
                added_total += len(new_entries)
                total_items += len(merged_ch)

            await self.store.set(KEY_TG_CACHE_INDEX, sorted(cached_index), secret=False)
            await self.store.set(KEY_TG_CURSORS, cursors, secret=False)
            await self.store.set(KEY_TG_CHANNEL_META, ch_meta, secret=False)
            meta = {
                "at": now,
                "total": total_items,
                "added": added_total,
                "channels": len(channels),
                "errors": errors,
                "img_v1": True,
            }
            await self.store.set(KEY_TG_META, meta, secret=False)
            return {
                "synced_channels": len(channels),
                "added": added_total,
                "total": total_items,
                "errors": errors,
                "channel_meta": ch_meta,
            }
        finally:
            if own_client:
                await client.aclose()

    async def list_tg_cache(
        self,
        query: str = "",
        channel: str = "",
        limit: int = 100,
        *,
        live: bool = False,
        channels: Optional[List[str]] = None,
        readonly=False,
    ) -> Dict[str, Any]:
        all_items = await self._load_all_tg_cache(readonly=readonly)
        meta = await self.store.get(KEY_TG_META, default=None)
        ch_meta = await self.store.get(KEY_TG_CHANNEL_META, default={}) or {}
        counts: Dict[str, int] = {}
        for it in all_items:
            ch_name = it.get("channel") or "unknown"
            counts[ch_name] = counts.get(ch_name, 0) + 1
        items = list(all_items)
        ch_filter = (channel or "").strip().lstrip("@").lower()
        if ch_filter:
            items = [it for it in items if (it.get("channel") or "").lower() == ch_filter]
        q_raw = (query or "").strip()
        q = q_raw.lower()
        if q:
            items = [
                it for it in items
                if q in (it.get("title") or "").lower() or q in (it.get("channel") or "").lower()
            ]

        live_added = 0
        live_errors: List[Dict[str, str]] = []
        if live and q_raw:
            cfg = await self.get_settings()
            target_chs = channels if channels is not None else (
                [channel.strip().lstrip("@")] if ch_filter else (cfg.tg_channels or [])
            )
            if target_chs:
                client, own_client = await self._tg_client(cfg)
                try:
                    sem = asyncio.Semaphore(4)
                    now = int(time.time())

                    async def _search_one(ch: str):
                        async with sem:
                            try:
                                cands, _, _ = await fetch_tg_channel_with_meta(Client(self, client, cfg), ch, keyword=q_raw, retries=1)
                                return ch, cands, None
                            except Exception as exc:
                                self.log.warning("实时搜索 TG 频道历史失败，%s", safe_error(exc))
                                return ch, [], safe_error(exc)

                    seen_urls = {it.get("url") for it in items if isinstance(it, dict) and it.get("url")}
                    results = await asyncio.gather(*(_search_one(ch) for ch in target_chs))
                    for ch, cands, err in results:
                        if err:
                            live_errors.append({"channel": ch, "error": err})
                            continue
                        for c in reversed(cands):
                            if not c.url or c.url in seen_urls:
                                continue
                            seen_urls.add(c.url)
                            entry = {
                                "link_type": c.link_type,
                                "url": c.url,
                                "password": c.password,
                                "title": c.title[:100],
                                "source": c.source,
                                "channel": ch,
                                "synced_at": now,
                                "from_live": True,
                            }
                            if c.image_url:
                                entry["image_url"] = c.image_url
                            items.append(entry)
                            live_added += 1
                finally:
                    if own_client:
                        await client.aclose()

        return {
            "items": items[: max(1, min(limit, 200))],
            "total": len(items),
            "all_total": len(all_items),
            "channel_counts": counts,
            "meta": meta,
            "channel_meta": ch_meta,
            "live_added": live_added,
            "live_errors": live_errors,
        }
