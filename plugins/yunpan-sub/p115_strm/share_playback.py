"""On-demand share receives and the exclusive allowlist for cleanup."""
import asyncio
import json
import re
import time

from .drive_api import DriveError
from .runlog import log_event
from .sync_engine import store_set_retry


class SharePlayback:
    KEY = 'share-received'
    PLAY_PROTECT_SECONDS = 4 * 3600
    LAST_PLAY_PERSIST_INTERVAL = 300

    def __init__(self, engine, cfg, store, drive):
        self.engine, self.cfg, self.store, self.drive = engine, cfg, store, drive
        self.index_lock = asyncio.Lock()
        self.schedule_lock = asyncio.Lock()
        self._active_streams: dict[str, int] = {}
        self._last_played_at: dict[str, int] = {}

    def effective_cleanup_hours(self) -> int:
        hours = int(getattr(self.cfg, 'share_cleanup_hours', 0) or 0)
        if hours > 0:
            return hours
        days = int(getattr(self.cfg, 'share_cleanup_days', 0) or 0)
        return days * 24 if days > 0 else 0

    def begin_play(self, fid: str):
        if not fid:
            return
        self._active_streams[fid] = self._active_streams.get(fid, 0) + 1
        self._last_played_at[fid] = int(time.time())

    def end_play(self, fid: str):
        if not fid:
            return
        left = self._active_streams.get(fid, 0) - 1
        if left > 0:
            self._active_streams[fid] = left
        else:
            self._active_streams.pop(fid, None)
        self._last_played_at[fid] = int(time.time())

    async def touch_played(self, fid: str, *, persist: bool = True):
        if not fid:
            return
        now = int(time.time())
        self._last_played_at[fid] = now
        if not persist:
            return
        async with self.index_lock:
            rows = dict(await self._load())
            entry = rows.get(fid)
            if not entry:
                return
            prev = int(entry.get('last_played_at') or 0)
            if now - prev < self.LAST_PLAY_PERSIST_INTERVAL:
                return
            updated = dict(entry, last_played_at=now)
            rows[fid] = updated
            root = await self.store.get(self.KEY, default={}) or {}
            if 'children' in root or len(json.dumps(rows).encode()) > 58000:
                await self.engine.save_manifest(self.KEY, rows)
            else:
                await store_set_retry(self.store, self.KEY, rows, secret=False)

    def _is_play_protected(self, fid: str, entry: dict, now: float, ttl_seconds: float) -> bool:
        if self._active_streams.get(fid, 0) > 0:
            return True
        last_played = max(int(entry.get('last_played_at') or 0), int(self._last_played_at.get(fid, 0)))
        if last_played > 0 and (now - last_played) < max(ttl_seconds, self.PLAY_PROTECT_SECONDS):
            return True
        return False

    async def _load(self):
        root = await self.store.get(self.KEY, default={}) or {}
        if 'children' in root:
            return await self.engine.load_manifest(self.KEY)
        return root

    async def snapshot(self):
        async with self.index_lock:
            return await self._load()

    async def update(self, fid, record, tracked, *, flush=True):
        async with self.index_lock:
            rows = dict(await self._load())
            if tracked:
                rows[fid] = tracked
            else:
                rows.pop(fid, None)
            # The SDK has a 64 KiB per-value ceiling. Once chunked, stay chunked.
            root = await self.store.get(self.KEY, default={}) or {}
            if 'children' in root or len(json.dumps(rows).encode()) > 58000:
                await self.engine.save_manifest(self.KEY, rows)
            else:
                await store_set_retry(self.store, self.KEY, rows, secret=False)
            self.engine.play_index.put(fid, record)
        if flush:
            await self.engine.play_index.flush()

    async def clear(self, fid, record, *, flush=True):
        self.drive.invalidate_links(record['pickcode'])
        self._last_played_at.pop(fid, None)
        empty = dict(record, pickcode='', received_fid='', received_at=0)
        await self.update(fid, empty, None, flush=flush)
        return empty

    async def resolve_play_pickcode(self, fid, record):
        if record.get('pickcode'):
            return record['pickcode']
        cid = self.cfg.share_receive_cid
        if not cid:
            raise DriveError('请先在「分享同步」设置独立的临时接收目录 CID 并保存后再播放')
        # Recover a receive persisted just before a crash during play-index flush.
        tracked = (await self.snapshot()).get(fid)
        if not tracked:
            received = await self.drive.share_receive_file(record['share_code'], record['receive_code'],
                record['share_fid'], cid, expected=record)
            now_ts = int(time.time())
            tracked = dict(scope=record['scope'], received_fid=received['file_id'], pickcode=received['pickcode'],
                           receive_cid=cid, name=received['name'], received_at=now_ts, last_played_at=now_ts)
        await self.update(fid, dict(record, **{k:v for k,v in tracked.items() if k not in ('name', 'last_played_at')}), tracked)
        return tracked['pickcode']

    async def sign(self, fid, record, **options):
        if record.get('source') != 'share':
            pc = record.get('pickcode', '')
            return pc, await self.drive.link_signed(pc, **options)
        async with self.engine.share_lock(fid):
            record = await self.engine.play_index.get(fid)
            if not record or record.get('source') != 'share': raise DriveError('分享播放记录不存在')
            pc = await self.resolve_play_pickcode(fid, record)
            try:
                signed = await self.drive.link_signed(pc, **options)
                await self.touch_played(fid)
                return pc, signed
            except DriveError as exc:
                # A missing URL can also mean download restrictions. Only receive
                # again when the old file is actually gone in this ambiguous case.
                if '可能已被删除' in str(exc):
                    cached = await self.engine.play_index.get(fid)
                    items, _ = await self.drive.receive_directory(cached['receive_cid'])
                    if cached['received_fid'] in items: raise
                elif not re.search(r'文件不存在|已删除|已被删除|文件已失效|file not found|missing|已移入回收站|错误码 800001', str(exc), re.I):
                    raise
            record = await self.clear(fid, await self.engine.play_index.get(fid))
            pc = await self.resolve_play_pickcode(fid, record)
            signed = await self.drive.link_signed(pc, **options)
            await self.touch_played(fid)
            return pc, signed

    async def cleanup_if_due(self, library_cids):
        async with self.schedule_lock:
            hours = self.effective_cleanup_hours()
            if not hours or not self.cfg.share_receive_cid: return
            try:
                last = await self.store.get('share-last-cleanup', default=None)
                now = int(time.time())
                sweep_interval = min(86400, max(1800, (hours * 3600) // 6))
                if last is not None and now - last < sweep_interval: return
                # Claim this interval before mutating the drive, even if a later
                # deletion fails or the host restarts during the sweep.
                await store_set_retry(self.store, 'share-last-cleanup', now)
                result = await self.cleanup(dry_run=False, library_cids=library_cids, hours=hours)
                if result['deleted']:
                    protected_note = (f"（已跳过 {result['skipped_playing']} 个播放中/近期观看缓存）"
                                      if result.get('skipped_playing') else '')
                    await log_event(self.store, 'info', '分享同步',
                                    '已自动清理 %d 个过期临时接收文件%s' % (result['deleted'], protected_note))
            except Exception:
                await log_event(self.store, 'warn', '分享同步', '自动清理未完成，请检查临时目录和登录状态')

    async def cleanup(self, days=None, dry_run=True, library_cids=None, *, hours=None):
        cid = self.cfg.share_receive_cid
        if hours is not None:
            eff_hours = int(hours)
        elif days is not None:
            eff_hours = int(days) * 24
        else:
            eff_hours = self.effective_cleanup_hours()
        eff_days = (eff_hours // 24) if (eff_hours % 24 == 0) else round(eff_hours / 24, 2)
        result = dict(dry_run=dry_run, hours=eff_hours, days=eff_days, eligible=0, deleted=0, skipped_playing=0)
        if not eff_hours or not cid: return result
        def policy():
            return (self.cfg.share_cleanup_days, int(getattr(self.cfg, 'share_cleanup_hours', 0) or 0),
                    self.cfg.cloud_cid, self.cfg.strm_directory, self.cfg.mappings)

        initial = policy()
        ttl_seconds = eff_hours * 3600
        now = time.time()
        cutoff = now - ttl_seconds
        rows = await self.snapshot()
        items = None
        dirty = False
        try:
            for fid, entry in rows.items():
                if entry.get('receive_cid') != cid or not 0 < entry.get('received_at', 0) < cutoff:
                    continue
                if self._is_play_protected(fid, entry, now, ttl_seconds):
                    result['skipped_playing'] += 1
                    continue
                remote = entry.get('received_fid', '')
                if not re.fullmatch('[1-9][0-9]{0,19}', remote) or not entry.get('pickcode'):
                    continue
                async with self.engine.share_lock(fid):
                    rec = await self.engine.play_index.get(fid)
                    cur_entry = (await self.snapshot()).get(fid)
                    if cur_entry != entry or not rec or rec.get('source') != 'share':
                        continue
                    if self._is_play_protected(fid, cur_entry, time.time(), ttl_seconds):
                        result['skipped_playing'] += 1
                        continue
                    if any(rec.get(k) != entry[k] for k in ('received_fid', 'pickcode', 'receive_cid')):
                        continue
                    if items is None:
                        listing, path = await self.drive.receive_directory(cid)
                        if library_cids and (not path or library_cids.intersection(
                                {cid, '0', *(str(p['cid']) for p in path)})):
                            raise DriveError('临时接收目录位于媒体库内或无法核实其路径，已停止清理')
                        items = dict(listing)
                    item = items.get(remote)
                    if (not item or item['is_dir'] or item['pickcode'] != entry['pickcode'] or
                            item['name'] != entry['name'] or cid != self.cfg.share_receive_cid):
                        continue
                    result['eligible'] += 1
                    if not dry_run:
                        if initial != policy():
                            raise DriveError('清理配置已变更，已停止清理')
                        await self.drive.mutate('delete', remote, cid)
                        items.pop(remote)
                        await self.clear(fid, rec, flush=False)
                        dirty = True
                        result['deleted'] += 1
        finally:
            if dirty:
                await self.engine.play_index.flush()
        return result
