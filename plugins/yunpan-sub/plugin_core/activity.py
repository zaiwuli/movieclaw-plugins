"""Bounded, newest-first activity feed and independent rolling minute counts."""
import asyncio
import re
import time
import uuid

from .models import _trim_json_list

KEY_ACTIVITY = 'activity_log_v1'
KEY_TOTALS = 'activity_minutes_v1'
METRICS = ('landed', 'upgraded', 'warnings', 'skipped')
TITLES = {
    'poll': '全量轮询', 'check': '订阅检查', 'episode': '单集检查',
    'batch_pause': '批量暂停', 'batch_resume': '批量启用', 'batch_check': '批量检查',
    'inbox_queued': '收件箱 · 等待确认', 'inbox_confirmed': '收件箱 · 人工确认',
    'inbox_ignored': '收件箱 · 已忽略', 'circuit_open': '片源熔断', 'circuit_closed': '片源恢复',
    'mc_bridge_landed': 'MC 智能分流 · 网盘秒存',
    'mc_bridge_reclaimed': 'MC 智能分流 · 切回网盘',
    'mc_bridge_pt_fallback': 'MC 智能分流 · 放行 PT',
    'mc_bridge_upgraded': 'MC 智能分流 · 网盘洗高码',
    're0_checkin': '影巢每日签到',
}
SOURCES = {'pansou': 'PanSou', 'tg': 'TG', 're0': 'RE0', 'nullbr': 'Nullbr'}


def event(kind, level='info', sub_id='', **values):
    # Never interpolate media titles, exception messages, URLs or user input.
    # The UI joins the display name by subscription id at read time.
    title = TITLES[kind]
    if level not in ('info', 'warn', 'error'):
        raise ValueError('无效事件级别')
    if not re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', sub_id or ''):
        sub_id = ''
    details = {k: values[k] for k in ('landed', 'upgraded', 'skipped', 'checked', 'failed', 'season',
                                      'episode', 'cooldown') if type(values.get(k)) is int and 0 <= values[k] <= 10**8}
    if kind.startswith('circuit_'):
        details['provider'] = source = values['provider']
        summary = SOURCES[source] + (f" · 冷却 {details['cooldown']} 秒" if kind == 'circuit_open' else ' · 可重新搜索')
    elif kind == 'poll' or kind.startswith('batch_'):
        summary = f"共 {details['checked']} 部 · 失败 {details['failed']} 部"
        if kind == 'poll':
            summary += f" · 入库 {details['landed']} 个文件"
    elif kind in ('check', 'episode'):
        summary = f"S{details['season']:02}E{details['episode']:02} · " if kind == 'episode' else ''
        if level == 'error':
            summary += '检查失败，请查看作品诊断'
        elif details.get('landed') or details.get('upgraded'):
            summary += f"新增 {details['landed']} · 洗版 {details['upgraded']}"
        else:
            summary += '跳过 · 无新文件入库'
        if level == 'warn':
            summary += ' · 部分来源异常'
    elif kind == 're0_checkin':
        summary = '已完成今日影巢签到'
    elif kind in ('mc_bridge_landed', 'mc_bridge_reclaimed', 'mc_bridge_pt_fallback', 'mc_bridge_upgraded'):
        if kind == 'mc_bridge_pt_fallback':
            summary = '未命中免费网盘源，已放行 PT 兜底'
        elif kind == 'mc_bridge_upgraded':
            summary = f"云端原子洗版升级 · 替换 {details.get('upgraded', 0)} 个高码文件"
        else:
            verb = 'PT 超时已切回网盘' if kind == 'mc_bridge_reclaimed' else '优先走网盘秒存'
            summary = f"{verb} · 入库 {details.get('landed', 0)} 个文件"
    else:
        summary = {'inbox_confirmed': '已创建追更任务', 'inbox_queued': '请核对作品和目标库',
                   'inbox_ignored': '已移出待确认列表'}[kind]
    return dict(id=uuid.uuid4().hex, ts=int(time.time()), kind=kind, level=level,
                sub_id=sub_id, title=title, summary=summary, details=details)


class Activity:
    def __init__(self, store, log):
        self.store, self.log = store, log
        self.lock = asyncio.Lock()

    async def read(self, *, sub_id='', kind='', level='', limit=120):
        rows = await self.store.get(KEY_ACTIVITY, default=[]) or []
        return [r for r in rows if isinstance(r, dict) and (not sub_id or r.get('sub_id') == sub_id)
                and (not kind or r.get('kind') == kind) and (not level or r.get('level') == level)][:limit]

    async def _minutes(self, minute):
        rows = await self.store.get(KEY_TOTALS, default=[]) or []
        return [row for row in rows if minute - 1440 < row[0] <= minute]

    async def stats(self):
        rows = await self._minutes(int(time.time()) // 60)
        return {key: sum(row[i] for row in rows) for i, key in enumerate(METRICS, 1)}

    async def record(self, kind, **values):
        # A telemetry storage failure must never turn a completed operation into a retry.
        try:
            async with self.lock:
                item = event(kind, **values)
                rows = _trim_json_list([item, *await self.read()], max_bytes=40000, max_items=120)
                await self.store.set(KEY_ACTIVITY, rows, secret=False)
                d = item['details'] if kind in ('check', 'episode') else {}
                counts = [d.get('landed', 0), d.get('upgraded', 0), int(item['level'] != 'info'), d.get('skipped', 0)]
                if any(counts):
                    minute = item['ts'] // 60
                    buckets = await self._minutes(minute)
                    if not buckets or buckets[-1][0] != minute:
                        buckets.append([minute, 0, 0, 0, 0])
                    for i, n in enumerate(counts, 1):
                        buckets[-1][i] += n
                    await self.store.set(KEY_TOTALS, buckets, secret=False)
        except Exception:
            self.log.warning('追更动态暂时无法保存')
