"""Pending-folder media discovery, deterministic decisions and CD2 execution."""
import asyncio
import posixpath as path
import re
import time
import uuid
from collections import Counter, defaultdict
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Dict

import httpx

from p115_strm.sync_engine import start_targeted_scan
from cd2_client import CD2File, CONFLICT_SKIP, normalize_cd2_path, normalize_sha1
from yunpan_sources import (SUBTITLE_EXTS, VIDEO_EXTS, RE_SEASON_DIR, evaluate_candidate_match,
                     normalize_title_key, parse_raw_title, parse_season_episode, sanitize_filename)
from .models import (AutoTidyConfig, ManualTidyArchiveBody, paths_overlap, tidy_path, PublicError, _trim_json_list,
                     KEY_AUTO_TIDY_CONFIG, KEY_AUTO_TIDY_LOG, KEY_AUTO_TIDY_SHA1)
from .routing import build_entry_dir_name, map_mc_to_cd2_path_ex, _same_115_mount


class TidyAction(str, Enum):
    ARCHIVE = "archive"
    DUPLICATE_SHA1 = "duplicate_sha1"
    DUPLICATE_LIBRARY = "duplicate_library"
    REDUNDANT = "redundant"
    SKIP = "skip"


@dataclass
class TidyMediaUnit:
    video: CD2File
    subtitles: list[CD2File] = field(default_factory=list)
    title: str = ""
    year: int | None = None
    season: int | None = None
    episode: int | None = None
    sha1: str = ""
    evidence: str = ""

    @property
    def kind(self):
        return "tv" if self.episode is not None else "movie"

    @property
    def code(self):
        return f"S{self.season:02d}E{self.episode:02d}" if self.kind == "tv" else "MOVIE"


@dataclass(frozen=True)
class TidyDecision:
    action: TidyAction
    unit: TidyMediaUnit
    target_dir: str = ""
    target_name: str = ""
    library_id: int | None = None
    library_name: str = ""
    tmdb_id: int | None = None
    confidence: float = 0
    reason: str = ""
    entry: str = ""
    scan_path: str = ""
    cloud: bool = True
    title: str = ""


def inside_source(file, source):
    full = file.full_path
    return (not file.is_directory and full.startswith(source + "/") and full == normalize_cd2_path(full)
            and path.basename(full) == file.name and not any(ord(c) < 32 for c in full))


def _parse(file, source):
    relative = file.full_path[len(source) + 1:]
    stem = path.splitext(file.name)[0]
    season, episode = parse_season_episode(relative) or (None, None)
    if episode and re.fullmatch(r"(?:S\d+)?(?:EP?)?\d+|第\d+集", stem, re.I):
        parents = reversed(relative.split("/")[:-1])
        stem = next((p for p in parents if not RE_SEASON_DIR.fullmatch(p)), "")
    # A bare release year between dots otherwise remains in the search title.
    parsed = parse_raw_title(re.sub(r"(?<=\.)(19\d\d|20\d\d)(?=\.|$)", r"(\1)", stem))
    return TidyMediaUnit(file, title=parsed.clean_title, year=parsed.year, season=season,
                         episode=episode, sha1=normalize_sha1(file.sha1), evidence=relative.replace('/', ' '))


def discover_units(files: list[CD2File], cfg: AutoTidyConfig) -> list[TidyMediaUnit]:
    return discover_batch(files, cfg)[0]


def discover_batch(files: list[CD2File], cfg: AutoTidyConfig) -> tuple[list[TidyMediaUnit], int]:
    videos, subs = defaultdict(list), defaultdict(list)
    ignored_small = 0
    units = []
    for file in sorted(files, key=lambda f: f.full_path):
        if not inside_source(file, cfg.source_dir):
            continue
        folder, ext = path.dirname(file.full_path), path.splitext(file.name)[1].lower()
        if ext in VIDEO_EXTS:
            if file.size < cfg.min_video_mb * 1024 ** 2:
                ignored_small += 1
                continue
            unit = _parse(file, cfg.source_dir)
            videos[folder].append(unit)
            units.append(unit)
        elif ext in SUBTITLE_EXTS:
            subs[folder].append(file)
    for folder, group in videos.items():
        _pair_subtitles(group, subs[folder])
    return units[:cfg.max_items_per_run], ignored_small


def _pair_subtitles(group, subtitles):
    for sub in subtitles:
        stem = path.splitext(sub.name)[0].casefold()
        matches = [u for u in group if (stem + '.').startswith(path.splitext(u.video.name)[0].casefold() + '.')]
        if not matches:
            code = parse_season_episode(sub.full_path)
            matches = [u for u in group if code == (u.season, u.episode)]
        if len(matches) == 1:
            matches[0].subtitles.append(sub)


def identify(unit, titles):
    accepted = {}
    for hit in titles:
        title = hit.get('title') or hit.get('name') or ''
        aliases = [hit.get('original_title'), hit.get('english_title'), *(hit.get('aliases') or [])]
        tid = str(hit.get('tmdb_id') or '')
        if (not title or not tid.isdecimal() or int(tid) <= 0 or hit.get('media_type') != unit.kind
                or normalize_title_key(unit.title) not in {normalize_title_key(t) for t in [title, *aliases] if t}):
            continue
        ok, _, _ = evaluate_candidate_match(
            unit.evidence, sub_title=title, sub_alt_titles=aliases, require_title_match=True,
            sub_year=hit.get('year'), sub_tmdb_id=int(tid), kind=unit.kind, season=unit.season or 1,
            is_anime=hit.get('is_anime', False), has_homonym_conflict=hit.get('has_homonym_conflict', False))
        if ok:
            accepted[tid] = hit
    return next(iter(accepted.values())) if len(accepted) == 1 else None


def _tags(hit, keys):
    tags = set()
    for key in keys:
        values = hit.get(key) or []
        for value in values if isinstance(values, list) else [values]:
            parts = (value.get(k) for k in ('name', 'id', 'iso_3166_1')) if isinstance(value, dict) else [value]
            for part in parts:
                if not part:
                    continue
                text = str(part).strip()
                if not text:
                    continue
                tags.add(text.casefold())
                for seg in re.split(r'[,，/、]+', text):
                    seg = seg.strip()
                    if seg:
                        tags.add(seg.casefold())
    return tags


def category_for(rules, unit, hit):
    genres = _tags(hit, ('genres', 'genre_ids'))
    countries = _tags(hit, ('countries', 'origin_country', 'production_countries', 'country'))
    words = ' '.join(
        str(x) for x in (unit.evidence, hit.get('title') or '', hit.get('original_title') or '', hit.get('english_title') or '') if x
    ).casefold()
    for rule in rules:
        if (rule.media_type in ('any', unit.kind)
                and (not rule.genres or any(g.casefold() in genres for g in rule.genres))
                and (not rule.countries or any(c.casefold() in countries for c in rule.countries))
                and (not rule.keywords or any(k.casefold() in words for k in rule.keywords))):
            return rule
    return None


@dataclass(frozen=True)
class LibraryRoot:
    folder: str
    original: str
    library_id: int
    name: str
    cloud: bool


def archive_target(unit, hit, folder, library, entry_dir=''):
    title = sanitize_filename(hit.get('title') or hit['name'])
    year = int(hit.get('year') or unit.year or 0) or None
    standard = build_entry_dir_name(title, year)
    entry = tidy_path(path.join(folder, path.basename((entry_dir or '').rstrip('/')) or standard))
    dest, name = entry, standard
    if unit.kind == 'tv':
        dest = path.join(entry, f'Season {unit.season:02d}')
        name = f'{title} {unit.code}'
    name += path.splitext(unit.video.name)[1].lower()
    decision = TidyDecision(TidyAction.ARCHIVE, unit, dest, name, tmdb_id=int(hit['tmdb_id']),
                            confidence=1, reason='作品匹配', entry=entry, title=hit.get('title') or hit['name'])
    if library:
        scan_path = path.join(library.original, path.relpath(entry, library.folder))
        decision = replace(decision, library_id=library.library_id, library_name=library.name,
                           scan_path=scan_path, cloud=library.cloud)
    return decision


def plan_unit(cfg, unit, hashes, target=None, episodes=()):
    if cfg.dedup_sha1 and unit.sha1 and unit.sha1 in hashes:
        matched = target or TidyDecision(TidyAction.DUPLICATE_SHA1, unit)
        return replace(matched, action=TidyAction.DUPLICATE_SHA1, target_dir=cfg.existing_dir,
                       target_name=unit.video.name, confidence=1, reason='文件指纹相同')
    if not target:
        return TidyDecision(TidyAction.REDUNDANT, unit, cfg.redundant_dir, unit.video.name,
                            reason='未找到唯一可信的作品')
    if cfg.dedup_library and unit.code in episodes:
        return replace(target, action=TidyAction.DUPLICATE_LIBRARY, target_dir=cfg.existing_dir,
                       target_name=unit.video.name, reason='作品或集数已入库')
    return target


def library_roots(cfg, libs, mapping):
    roots = []
    for lib in libs:
        folders = []
        for f in lib.get('cloud_folders') or []:
            if isinstance(f, dict):
                folders.extend((f.get(k), True) for k in ('display_path', 'path'))
            else:
                folders.append((f, True))
        folders.extend((p, False) for p in [lib.get('primary_root'), *(lib.get('root_paths') or [])])
        for raw, cloud in folders:
            if not raw:
                continue
            original = normalize_cd2_path(raw)
            mapped, ok = map_mc_to_cd2_path_ex(original, mapping)
            if any(paths_overlap(cfg.source_dir, p) for p in (original, mapped)):
                raise PublicError(409, '待整理目录不能与 MovieClaw 媒体库重叠')
            if ok or _same_115_mount(cfg.source_dir, original):
                roots.append(LibraryRoot(mapped, original, lib['id'], lib.get('name', ''), cloud))
    return roots


async def enrich_sha1(client, cookie, units):
    """Best effort. Never send the cookie to a redirect or accept ambiguous matches."""
    folders = defaultdict(list)
    for unit in units:
        if not unit.sha1:
            folders[path.dirname(unit.video.full_path)].append(unit)
    headers = {'Cookie': cookie, 'Referer': 'https://115.com/',
               'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36'}
    async def get(url, **params):
        response = await client.get(url, headers=headers, params=params, timeout=12, follow_redirects=False)
        response.raise_for_status()
        return response.json()
    for folder, group in folders.items():
        try:
            relative = '/' + '/'.join(folder.strip('/').split('/')[1:])
            cid = str((await get('https://webapi.115.com/files/getid', path=relative)).get('id') or '')
            if not cid.isdecimal() or cid == '0':
                continue
            listing = await get('https://webapi.115.com/files', cid=cid, offset=0, limit=1000, show_dir=0)
            if not listing.get('state'):
                # webapi.115.com/files may reject with errNo 230012; fall back to aps natsort listing.
                listing = await get(
                    'https://aps.115.com/natsort/files.php',
                    aid=1, cid=cid, o='file_name', asc=1, offset=0,
                    show_dir=0, limit=1000, natsort=1, format='json', fc_mix=0,
                )
            if not listing.get('state'):
                continue
            by_key = defaultdict(list)
            for f in listing.get('data') or []:
                by_key[f.get('n'), int(f.get('s') or 0)].append(normalize_sha1(f.get('sha') or f.get('sha1')))
            for unit in group:
                matches = by_key[unit.video.name, unit.video.size]
                if len(matches) == 1:
                    unit.sha1 = matches[0]
        except (httpx.HTTPError, TypeError, ValueError, AttributeError):
            continue


def transfers(decision):
    unit = decision.unit
    old = path.splitext(unit.video.name)[0]
    new = path.splitext(decision.target_name)[0]
    for sub in unit.subtitles:
        name = sub.name
        if decision.action == TidyAction.ARCHIVE:
            if name.casefold().startswith(old.casefold() + '.'):
                suffix = name[len(old):]
            else:
                suffix = re.search(r'(?:\.[a-zA-Z\u3400-\u9fff-]{2,10})*\.[^.]+$', name)[0]
            name = new + suffix
        yield sub, name
    # Leave the video discoverable until all companion moves have succeeded.
    yield unit.video, decision.target_name


def same_file(expected, actual, full_path):
    return (actual and actual.full_path == full_path and not actual.is_directory and actual.size == expected.size
            and (not expected.id or expected.id == actual.id)
            and (not expected.sha1 or not actual.sha1 or expected.sha1.lower() == actual.sha1.lower()))


async def _restore_source_name(cd, source, original, renamed, target):
    """Undo only our rename, and only if neither final nor original name is occupied."""
    try:
        candidate = replace(original, full_path=renamed, name=path.basename(renamed))
        if (inside_source(original, source) and inside_source(candidate, source)
                and not await cd.find_file_by_path(target)
                and same_file(original, await cd.find_file_by_path(renamed), renamed)
                and not await cd.find_file_by_path(original.full_path)):
            await cd.rename_files([(renamed, original.name)])
    except Exception:
        # The original move error remains authoritative if CD2 is unavailable.
        return


async def apply_decision(cd, cfg, decision, reserved, dry):
    dest = tidy_path(decision.target_dir)
    if paths_overlap(cfg.source_dir, dest) or not _same_115_mount(cfg.source_dir, dest):
        raise ValueError('unsafe destination')
    batch = list(transfers(decision))
    outputs = set()
    for file, name in batch:
        target = tidy_path(path.join(dest, name))
        if (not inside_source(file, cfg.source_dir) or name != path.basename(name)
                or target.casefold() in outputs | reserved or await cd.find_file_by_path(target)):
            return False
        if not same_file(file, await cd.find_file_by_path(file.full_path), file.full_path):
            return False
        outputs.add(target.casefold())
        if name != file.name and await cd.find_file_by_path(path.join(path.dirname(file.full_path), name)):
            return False
    if not dry:
        await cd.ensure_folder(dest)
        for file, name in batch:
            src = file.full_path
            if not inside_source(file, cfg.source_dir) or not same_file(file, await cd.find_file_by_path(src), src):
                return False
            # Rename only in the source folder. A skipped move must never rename an existing library file.
            if name != file.name:
                renamed = path.join(path.dirname(src), name)
                if await cd.find_file_by_path(renamed):
                    return False
                await cd.rename_files([(src, name)])
                src = renamed
            target = path.join(dest, name)
            moved = False
            try:
                if not inside_source(replace(file, full_path=src, name=name), cfg.source_dir):
                    return False
                if src != file.full_path and not same_file(file, await cd.find_file_by_path(src), src):
                    return False
                await cd.move_files([src], dest, conflict_policy=CONFLICT_SKIP)
                if await cd.find_file_by_path(src) or not same_file(file, await cd.find_file_by_path(target), target):
                    return False
                moved = True
            finally:
                if not moved and src != file.full_path:
                    await _restore_source_name(cd, cfg.source_dir, file, src, target)
    reserved.update(outputs)
    return True


async def cleanup_source_parents(cd, source, video):
    folder = path.dirname(video.full_path)
    cleaned = 0
    while folder.startswith(source + '/'):
        try:
            if not await cd.safe_delete_empty_source_dir(folder, source):
                break
        except Exception:
            # An optional cleanup failure cannot invalidate a verified move.
            break
        cleaned += 1
        folder = path.dirname(folder)
    return cleaned


class AutoTidyMixin:
    async def auto_tidy_tick(self):
        if self._tidy_lock.locked():
            return
        try:
            return await self.run_auto_tidy(False, scheduled=True)
        except Exception:
            self.log.warning('云端自动整理暂停，请检查目录配置与连接')

    async def auto_tidy_status(self):
        cfg = await self.get_auto_tidy_config()
        history = await self.store.get(KEY_AUTO_TIDY_LOG, default=[]) or []
        cached = await self.store.get(KEY_AUTO_TIDY_SHA1, default=[]) or []
        return dict(enabled=cfg.enabled, running=self._tidy_lock.locked(), history=history,
                    next_run=self._tidy_next if cfg.enabled else None, sha1_cache_count=len(cached))

    async def reset_auto_tidy_sha1(self):
        async with self._tidy_lock:
            await self.store.set(KEY_AUTO_TIDY_SHA1, [], secret=False)
        return dict(sha1_cache_count=0)

    async def get_auto_tidy_config(self):
        return AutoTidyConfig.model_validate(await self.store.get(KEY_AUTO_TIDY_CONFIG, default={}) or {})

    async def _tidy_libraries(self, cfg, settings):
        raw = await self.ops.call('library.list', {'scope': 'all'})
        libs = raw.get('items') if isinstance(raw, dict) else raw
        if not isinstance(libs, list) or not all(isinstance(lb, dict) for lb in libs):
            raise PublicError(503, '暂时无法核实 MovieClaw 媒体库目录')
        return libs, library_roots(cfg, libs, settings.cd2_root_map)

    async def save_auto_tidy_config(self, cfg):
        async with self._tidy_lock:
            if cfg.source_dir:
                await self._tidy_libraries(cfg, await self.get_settings())
            await self.store.set(KEY_AUTO_TIDY_CONFIG, cfg.model_dump(), secret=False)
            self._tidy_next = 0.0
        if cfg.enabled and not getattr(self, '_tidy_host_scheduled', False):
            self._start_auto_tidy_fallback()
        elif not cfg.enabled:
            await self.stop_auto_tidy_loop()
        return cfg

    def _start_auto_tidy_fallback(self):
        task = getattr(self, '_tidy_fallback_task', None)
        if task is not None and not task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _runner():
            try:
                while True:
                    await asyncio.sleep(60)
                    cfg = await self.get_auto_tidy_config()
                    if not cfg.enabled or getattr(self, '_tidy_host_scheduled', False):
                        return
                    await self.auto_tidy_tick()
            except asyncio.CancelledError:
                return

        self._tidy_fallback_task = loop.create_task(_runner(), name='cd2-auto-tidy-fallback')

    async def stop_auto_tidy_loop(self):
        task = getattr(self, '_tidy_fallback_task', None)
        self._tidy_fallback_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _tidy_target(self, cfg, unit, libs, roots):
        if not unit.title:
            return None
        hit = identify(unit, await self.search_tmdb_titles(unit.title, unit.kind))
        if not hit:
            return None
        return await self._route_tidy_hit(cfg, unit, libs, roots, hit)

    async def _route_tidy_hit(self, cfg, unit, libs, roots, hit, library_id=None):
        rule = category_for(cfg.category_rules, unit, hit) if library_id is None else None
        if rule:
            containing = [r for r in roots if (rule.target_dir + '/').startswith(r.folder.rstrip('/') + '/')]
            library = max(containing, key=lambda r: len(r.folder), default=None)
            return archive_target(unit, hit, rule.target_dir, library)
        route = {}
        if library_id is not None:
            route = {'library_id': library_id}
        elif cfg.use_mc_routing:
            route = await self.resolve_auto_library(hit.get('title') or hit['name'], unit.kind,
                                                    hit.get('year'), int(hit['tmdb_id']))
        pool = [lib for lib in libs if lib.get('kind') == unit.kind]
        chosen = next((lb for lb in libs if str(lb['id']) == str(route.get('library_id'))), None)
        if not chosen and library_id is not None:
            raise PublicError(409, '指定媒体库已不可用，请刷新媒体库列表')
        if not chosen:
            chosen = min(pool, key=lambda lb: (not lb.get('is_default'), bool(lb.get('match_rules'))), default=None)
            route = {}
        if not chosen:
            raise PublicError(422, '没有匹配的媒体库，请指定目标库')
        original, cloud = self._pick_library_root(chosen)
        library = next((r for r in roots if r.library_id == chosen['id'] and r.cloud == cloud
                        and r.original == normalize_cd2_path(original)), None)
        if not library or not _same_115_mount(cfg.source_dir, library.folder):
            return TidyDecision(TidyAction.SKIP, unit, library_id=chosen['id'], library_name=chosen.get('name', ''),
                                title=hit.get('title') or hit['name'], tmdb_id=int(hit['tmdb_id']),
                                reason='目标媒体库未映射 CD2 路径，请检查路径映射设置')
        return archive_target(unit, hit, library.folder, library, route.get('entry_dir'))

    async def _scan_tidy_entries(self, library_id, cloud, entries):
        body = {'cloud_paths' if cloud else 'paths': sorted(entries)}
        return await start_targeted_scan(self.ops, {'library_id': library_id, 'body': body}, self._scan_retry_delay)

    async def _manual_tidy_hit(self, body):
        hit = dict(title=body.title, tmdb_id=body.tmdb_id, media_type=body.media_type, year=body.year)
        try:
            details = await self.ops.call('discover.get-title-details', {
                'title_ref': f'tmdb:{body.media_type}:{body.tmdb_id}'})
        except Exception:
            return hit
        if isinstance(details, dict) and isinstance(details.get('data'), dict):
            details = details['data']
        if isinstance(details, dict):
            for obj in (details.get('title'), details, details.get('metadata')):
                if isinstance(obj, dict):
                    for key in ('genres', 'genre_ids', 'countries', 'origin_country', 'production_countries', 'country'):
                        if obj.get(key):
                            hit.setdefault(key, obj[key])
        return hit

    async def manual_archive_tidy_item(self, body: ManualTidyArchiveBody) -> Dict[str, Any]:
        async with self._tidy_lock:
            cfg = await self.get_auto_tidy_config()
            if not cfg.source_dir:
                raise PublicError(422, '请先配置三个独立的整理目录')
            source = body.source_path
            probe = CD2File(name=path.basename(source), full_path=source)
            allowed_root = next((root for root in (cfg.source_dir, cfg.redundant_dir)
                                 if root and inside_source(probe, root)), None)
            if not allowed_root:
                raise PublicError(400, '仅允许归档待整理目录或冗余目录内的视频文件')
            if sanitize_filename(body.title) in ('', '.', '..') or any(ord(c) < 32 for c in body.title):
                raise PublicError(422, '请填写有效的作品名称')
            settings = await self.get_settings()
            cd = self._make_cd2(settings)
            try:
                video = await cd.find_file_by_path(source)
                if not video:
                    raise PublicError(404, '源文件不存在，请重新预览')
                if (video.full_path != source or not inside_source(video, allowed_root)
                        or path.splitext(video.name)[1].lower() not in VIDEO_EXTS):
                    raise PublicError(400, '仅允许归档待整理目录或冗余目录内的视频文件')
                unit = _parse(video, allowed_root)
                unit.title, unit.year = body.title, body.year
                if body.media_type == 'tv':
                    unit.season, unit.episode = body.season or 1, body.episode or unit.episode
                    if not unit.episode or not 1 <= unit.episode <= 9999:
                        raise PublicError(422, '剧集归档需要明确集号')
                else:
                    unit.season = unit.episode = None

                # Include sibling videos to avoid taking an ambiguous subtitle from another release.
                folder = path.dirname(source)
                group, subtitles = [unit], []
                for sibling in await cd.walk_files(folder, max_depth=0):
                    if path.dirname(sibling.full_path) != folder or not inside_source(sibling, allowed_root):
                        continue
                    ext = path.splitext(sibling.name)[1].lower()
                    if ext in SUBTITLE_EXTS:
                        subtitles.append(sibling)
                    elif ext in VIDEO_EXTS and sibling.full_path != source:
                        group.append(_parse(sibling, allowed_root))
                _pair_subtitles(group, subtitles)
                libs, roots = await self._tidy_libraries(cfg, settings)
                hit = await self._manual_tidy_hit(body)
                decision = await self._route_tidy_hit(cfg, unit, libs, roots, hit, body.library_id)
                if (decision.action != TidyAction.ARCHIVE or not _same_115_mount(allowed_root, decision.target_dir)
                        or any(paths_overlap(root, decision.target_dir)
                               for root in (cfg.source_dir, cfg.redundant_dir, cfg.existing_dir))):
                    raise PublicError(422, '目标媒体库未映射到同一 115 挂载下的独立目录')
                move_cfg = cfg.model_copy(update={'source_dir': allowed_root})
                async with self._destination_locks.setdefault(decision.entry.casefold(), asyncio.Lock()):
                    if not await apply_decision(cd, move_cfg, decision, set(), False):
                        raise PublicError(409, '目标已存在同名文件或源文件状态已变化')
                if unit.sha1:
                    saved = await self.store.get(KEY_AUTO_TIDY_SHA1, default=[]) or []
                    hashes = dict.fromkeys(h for h in map(normalize_sha1, saved) if h and h != unit.sha1)
                    hashes[unit.sha1] = None
                    await self.store.set(KEY_AUTO_TIDY_SHA1, list(hashes)[-1000:], secret=False)
                cleaned = await cleanup_source_parents(cd, allowed_root, video) if cfg.cleanup_empty_dirs else 0
                strm_triggered = self._notify_strm_archived('auto_tidy_manual')
                scan_triggered, scan_failures = False, 0
                if decision.library_id and decision.scan_path:
                    scan_triggered = await self._scan_tidy_entries(decision.library_id, decision.cloud,
                                                                   [decision.scan_path])
                    scan_failures = int(not scan_triggered)
                return dict(ok=True, action='archive', source_path=source, target_dir=decision.target_dir,
                            target_name=decision.target_name, library_id=decision.library_id,
                            library_name=decision.library_name, subtitles=len(unit.subtitles),
                            cleaned_empty_dirs=cleaned, scan_triggered=scan_triggered,
                            scan_failures=scan_failures, strm_triggered=strm_triggered)
            finally:
                await cd.close()

    async def run_auto_tidy(self, dry_run: bool = True, *, scheduled=False):
        async with self._tidy_lock:
            cfg = await self.get_auto_tidy_config()
            if scheduled:
                if not cfg.enabled or time.time() < self._tidy_next:
                    return
                self._tidy_next = time.time() + cfg.interval_minutes * 60
            if not cfg.source_dir:
                raise PublicError(422, '请先配置三个独立的整理目录')
            settings = await self.get_settings()
            libs, roots = await self._tidy_libraries(cfg, settings)
            cd = self._make_cd2(settings)
            try:
                units, ignored_small = discover_batch(await cd.walk_files(cfg.source_dir), cfg)
                cookie = self.effective_cookie_115(settings) if cfg.dedup_sha1 else ''
                session = (httpx.AsyncClient(trust_env=False) if cookie and self.http_client is None
                           else nullcontext(self.http_client))
                async with session as client:
                    if cookie:
                        await enrich_sha1(client, cookie, units)
                    result = await self._tidy_batch(cd, cfg, units, libs, roots, dry_run, client, cookie, ignored_small)
                    result['strm_triggered'] = bool(not dry_run and result['counts'].get('archive')
                                                    and self._notify_strm_archived('auto_tidy'))
                    if scheduled:
                        result.pop('items')  # Scheduler output may be retained by the host.
                    return result
            finally:
                await cd.close()

    async def _tidy_batch(self, cd, cfg, units, libs, roots, dry, client, cookie, ignored_small):
        saved = await self.store.get(KEY_AUTO_TIDY_SHA1, default=[]) or []
        hashes = dict.fromkeys(h for h in map(normalize_sha1, saved) if h)
        planned, scans = defaultdict(set), defaultdict(set)
        reserved, items = set(), []
        cleaned = 0
        for unit in units:
            decision = TidyDecision(TidyAction.SKIP, unit)
            try:
                target = None
                if not (cfg.dedup_sha1 and unit.sha1 in hashes):
                    target = await self._tidy_target(cfg, unit, libs, roots)
                if target:
                    decision = target
                key = target.entry.casefold() if target else ''
                lock = self._destination_locks.setdefault(key, asyncio.Lock()) if key and not dry else nullcontext()
                async with lock:
                    episodes = planned[key]
                    if key and (cfg.dedup_sha1 or cfg.dedup_library) and await cd.find_file_by_path(target.entry):
                        existing = [TidyMediaUnit(f, sha1=normalize_sha1(f.sha1))
                                    for f in await cd.walk_files(target.entry, max_depth=2)
                                    if path.splitext(f.name)[1].lower() in VIDEO_EXTS]
                        if cookie:
                            await enrich_sha1(client, cookie, existing)
                        for prior in existing:
                            if prior.sha1 and cfg.dedup_sha1:
                                hashes[prior.sha1] = None
                            if unit.kind == 'movie':
                                episodes.add('MOVIE')
                            elif code := parse_season_episode(prior.video.full_path):
                                episodes.add('S%02dE%02d' % code)
                    decision = plan_unit(cfg, unit, hashes, target, episodes)
                    if decision.action != TidyAction.SKIP and not await apply_decision(cd, cfg, decision, reserved, dry):
                        decision = replace(decision, action=TidyAction.SKIP, reason='同名冲突或文件状态已变化')
                    if decision.action == TidyAction.ARCHIVE:
                        episodes.add(unit.code)
                        if unit.sha1:
                            hashes.pop(unit.sha1, None)
                            hashes[unit.sha1] = None
                        if decision.library_id and decision.scan_path:
                            scans[decision.library_id, decision.cloud].add(decision.scan_path)
            except Exception:
                decision = replace(decision, action=TidyAction.SKIP, reason='读取或执行失败，请检查目录与权限')
            if cfg.cleanup_empty_dirs and not dry and decision.action != TidyAction.SKIP:
                cleaned += await cleanup_source_parents(cd, cfg.source_dir, unit.video)
            items.append(dict(action=decision.action.value, reason=decision.reason, tmdb_id=decision.tmdb_id,
                              source_name=unit.video.name, title=decision.title or unit.title,
                              source_path=unit.video.full_path, media_type=unit.kind,
                              parsed_season=unit.season, parsed_episode=unit.episode,
                              target_name=decision.target_name, target_dir=decision.target_dir,
                              library_name=decision.library_name, library_id=decision.library_id,
                              episode=unit.code, subtitles=len(unit.subtitles)))
        counts = dict(Counter(i['action'] for i in items))
        result = dict(dry_run=dry, items=items, counts=counts, scan_failures=0,
                      ignored_small=ignored_small, cleaned_empty_dirs=cleaned)
        if dry:
            return result
        for (library_id, cloud), entries in scans.items():
            if not await self._scan_tidy_entries(library_id, cloud, entries):
                result['scan_failures'] += 1
        index = list(hashes)[-1000:]
        if index != saved:
            await self.store.set(KEY_AUTO_TIDY_SHA1, index, secret=False)
        history = await self.store.get(KEY_AUTO_TIDY_LOG, default=[]) or []
        summary = dict(time=int(time.time()), counts=counts, scan_failures=result['scan_failures'],
                       ignored_small=ignored_small, cleaned_empty_dirs=cleaned)
        await self.store.set(KEY_AUTO_TIDY_LOG, _trim_json_list([summary, *history], 36000, 120), secret=False)
        failed = counts.get('redundant', 0) + counts.get('skip', 0)
        if cfg.send_failed_to_inbox and failed:
            await self.add_pending_inbox(dict(id=uuid.uuid4().hex, source='auto_tidy', created_at=summary['time'],
                                              guessed_title=f'云端自动整理有 {failed} 项需检查，请查看待整理和冗余目录'))
        return result
