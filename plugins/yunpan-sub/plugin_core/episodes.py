"""Read-only projection of stored history. Never fetch a share or migrate plugin data."""
import re
from collections import Counter, defaultdict

from .models import PublicError
from yunpan_sources import extract_media_specs, normalize_title_key, parse_season_episode

RESOLUTIONS = {"480P": 480, "576P": 576, "720P": 720, "1080P": 1080, "4K": 2160, "8K": 4320}
SOURCES = {"REMUX", "BluRay", "WEB-DL", "WebRip", "HDTV"}
PROVIDERS = {"pansou", "tg", "re0", "nullbr", "manual", "115", "magnet", "ed2k"}


def number(value):
    text = str(value)
    return int(text) if re.fullmatch(r"[0-9]{1,18}", text) else 0


def episode_key(value, season):
    match = re.fullmatch(r"(?:S(\d{1,2}))?E?(\d{1,4})", str(value), re.I)
    if match:
        sn, ep = int(match[1] or season), int(match[2])
        if 1 <= sn <= 99 and ep:
            return sn, ep


def labels(info):
    # Emit normalized tokens only. Never return filenames, URLs, paths or raw fields.
    text = ' '.join(str(info.get(k) or '') for k in ('name', 'resolution', 'quality', 'source', 'specs'))
    specs = extract_media_specs(text)
    resolution = next((s for s in specs if s in RESOLUTIONS), '')
    if not resolution:
        low = re.search(r'(?i)\b(480|576)p\b', text)
        resolution = low[1] + 'P' if low else ''
    source = str(info.get('source') or info.get('link_type') or '').lower()
    if source not in PROVIDERS:
        source = next((s for s in specs if s in SOURCES), '')
    return dict(quality=specs, resolution=resolution, source=source,
                size=number(info.get('size')), score=number(info.get('score')))


def inbox_entries(sub, inbox, season):
    title = normalize_title_key(sub.get('title') or '')
    for item in inbox:
        sid = item.get('sub_id') or item.get('subscription_id')
        if sid:
            if sid != sub.get('id'):
                continue
        else:
            if item.get('guessed_kind', item.get('kind')) == 'movie':
                continue
            if item.get('tmdb_id') and sub.get('tmdb_id'):
                if str(item['tmdb_id']) != str(sub['tmdb_id']):
                    continue
            elif not title or normalize_title_key(item.get('guessed_title') or item.get('title') or '') != title:
                continue
            year = item.get('guessed_year') or item.get('year')
            if year and sub.get('year') and str(year) != str(sub['year']):
                continue
        sn = number(item.get('guessed_season') or item.get('season')) or season
        key = episode_key(item.get('code') or item.get('episode') or item.get('guessed_episode'), sn)
        if key:
            yield key, labels(item)
        for text in [item.get('raw_text', ''), *(item.get('snap_names') or [])]:
            # Avoid interpreting years, share codes and URL parameters as episode numbers.
            text = re.sub(r'(?i)(?:https?://|magnet:|ed2k://)\S+', '', str(text))
            for match in re.finditer(r'(?i)(?<![a-z0-9])(?:S(\d{1,2})[ ._-]*)?E(?:P)?(\d{1,4})(?!\d)|第\s*(\d{1,4})\s*集', text):
                key = episode_key(match[2] or match[3], int(match[1] or sn))
                if key:
                    yield key, labels(dict(item, name=text))


def allowed(sub, sn, ep):
    current = number(sub.get('season')) or 1
    selected = sub.get('target_episodes') or []
    total = number(sub.get('total_episodes'))
    if current != sn:
        return bool(sub.get('allow_multi_season') and not selected)
    return (not selected or ep in selected) and (not total or ep <= total)


def targeted(sub, action):
    if not action:
        return sub
    current = number(sub.get('season')) or 1
    sn = action.season or current
    if sub.get('kind') != 'tv' or not allowed(sub, sn, action.target_episodes[0]):
        raise PublicError(422, '只能检查订阅范围内的剧集')
    total = sub.get('total_episodes') if sn == current else None
    scoped = dict(sub, season=sn, total_episodes=total, target_episodes=action.target_episodes)
    if sn != current:
        scoped['_targeted_cross_season'] = True
    return scoped


def episode_matrix(sub, inbox, settings, *, summary_only=False):
    current = number(sub.get('season')) or 1
    landed, pending = {}, {}
    known = defaultdict(set)
    selected = {number(n) for n in sub.get('target_episodes') or [] if 0 < number(n) <= 9999}
    if sub.get('kind') == 'tv':
        for value in sub.get('landed_episodes') or []:
            if key := episode_key(value, current):
                landed[key] = {}
        for value, info in (sub.get('episode_scores') or {}).items():
            if (key := episode_key(value, current)) and isinstance(info, dict):
                landed[key] = labels(info)
        # Older releases renamed the video before saving episode_scores. Recover
        # its original tags only when episode and byte count identify one release.
        legacy = defaultdict(list)
        for record in sub.get('landed_files') or []:
            name, _, size = str(record).rpartition(':')
            if name and number(size):
                key = parse_season_episode(name, default_season=current)
                if key in landed and landed[key].get('size') == number(size) and not landed[key]['resolution']:
                    legacy[key].append(name)
        for key, names in legacy.items():
            if len(names) == 1:
                landed[key] = labels(dict(landed[key], name=names[0]))
        pending = dict(inbox_entries(sub, inbox, current))
        for sn, ep in landed.keys() | pending.keys():
            known[sn].add(ep)
        known[current].update(selected)
    preference = labels({'resolution': settings.prefer_resolution})['resolution']
    limit = RESOLUTIONS.get(preference, 1080)
    counts, seasons = Counter(), []
    for sn, seen in sorted(known.items()):
        total = min(9999, number(sub.get('total_episodes'))) if sn == current else 0
        # A season without a declared length ends at its highest known episode.
        end = total or max(seen, default=0)
        if sn != current and not allowed(sub, sn, 1):
            end = 0
        # The list endpoint only visits recorded episodes, even for a 9,999-episode show.
        # Every unobserved slot is either missing or outside an explicit selection.
        expected = sum(ep <= end for ep in selected) if selected else end
        counts['missing'] += expected
        rows = []
        for ep in sorted(seen if summary_only else seen.union(range(1, end + 1))):
            key = (sn, ep)
            tags = {}
            if ep > end or (selected and ep not in selected):
                status = 'excluded'
            elif key in landed:
                tags = landed[key] or labels({})
                low = 0 < RESOLUTIONS.get(tags['resolution'], 0) < limit
                status = 'upgradable' if sub.get('best_version') and low else 'landed'
            elif key in pending:
                status, tags = 'pending_inbox', pending[key]
            else:
                status = 'missing'
            if status not in ('missing', 'excluded'):
                counts['missing'] -= 1
                counts[status] += 1
            if not summary_only:
                rows.append(dict(episode=ep, code=f'S{sn:02d}E{ep:02d}', status=status, **tags))
        if not summary_only:
            seasons.append(dict(season=sn, episodes=rows))
    summary = dict(landed_count=counts['landed'], missing_count=counts['missing'],
                   upgradable_count=counts['upgradable'], pending_count=counts['pending_inbox'],
                   total_expected=sum(counts.values()))
    if summary_only:
        return summary
    return dict(sub_id=sub['id'], seasons=seasons, summary=summary)
