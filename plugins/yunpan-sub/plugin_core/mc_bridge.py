"""MovieClaw native subscription bridge: Cloud-first + PT fallback + timed cloud reclaim.

Uses only official MovieClaw HOST_OPS and domain events (Scheme A, zero core hooks):
- Reads MovieClaw subscriptions (``subscriptions.list`` / ``subscriptions.get``)
- Checks live qB/downloader tasks (``subscriptions.list-active-downloads``) fail-closed to never collide
- Briefly pauses PT tracking only during an active cloud check/transfer and ALWAYS restores
  it in ``finally`` (shielded against cancellation) so no subscription is ever stranded in ``paused``
- Immediately falls back to PT (``subscriptions.search-missing-resources``) when cloud has
  no free/allowed 115 source
- Reclaims back to cloud if PT has not downloaded/grabbed within ``mc_bridge_pt_reclaim_minutes``
  (or on ``subscription.download_stuck``) and cloud now has a valid 115 source.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import re
import time
from typing import Any, Dict, List, Optional, Tuple

from yunpan_sources import parse_115_share_code, score_media_quality
from providers import safe_error
from providers.re0 import Re0

from .diagnostics import message as diag_message
from .models import (
    KEY_MC_BRIDGE,
    KEY_MC_BRIDGE_SHARES,
    KEY_MC_DEAD_SHARES,
    RE0_MAX_RESOLVES_PER_CHECK,
    PluginSettings,
    PublicError,
    _is_anime_from_genres,
)

MC_BRIDGE_OPS = (
    "subscriptions.list",
    "subscriptions.get",
    "subscriptions.set-tracking-state",
    "subscriptions.list-active-downloads",
    "subscriptions.search-missing-resources",
)

MC_CLASS_LABELS = {
    "cloud_checking": "正在查网盘",
    "cloud_landed": "已走网盘秒存",
    "cloud_reclaimed": "PT超时·已切回网盘",
    "pt_fallback": "网盘暂无源·交PT下载",
    "pt_downloading": "PT下载中·网盘让路",
    "completed": "已入库完成",
    "unreleased": "尚未上映·等档期",
    "exempt": "不走分流",
    "paused_user": "MovieClaw 已暂停",
    "pending": "待首次查网盘",
}

_UNRELEASED_STATUSES = frozenset({
    "planned",
    "in production",
    "post production",
    "upcoming",
    "rumored",
})

_PROVIDER_ZH = {
    "tg": "TG 频道",
    "re0": "影巢 RE0",
    "pansou": "PanSou",
    "nullbr": "Nullbr",
}

_ACTIVE_DL_STUCK = frozenset({"stalled", "stalleddl", "error", "missing", "missingfiles", "failed", "pauseddl"})
_MAX_BRIDGE_RECORDS = 220
_MAX_BRIDGE_BYTES = 48000
_MAX_SAVED_SHARES_PER_SUB = 5
_MAX_SAVED_SHARES_BYTES = 48000
_DEAD_SHARE_TTL_SECONDS = 24 * 3600
_MAX_DEAD_SHARES = 120
_MAX_DEAD_SHARES_BYTES = 16000
_AUTO_RESCAN_DELAY_SECONDS = 300
_MAX_AUTO_RESCANS = 2
_UPGRADE_CHECK_INTERVAL_SECONDS = 6 * 3600
_MAX_UPGRADES_PER_POLL = 3

PIPELINE_LABELS = {
    "115_saved": "网盘已秒存 · 等 MovieClaw 扫库",
    "mc_imported": "已入库 · 爆米花可播",
}


def _format_cloud_miss_detail(cloud_res: Optional[Dict[str, Any]], cfg: PluginSettings) -> str:
    """Build a plain-language, title-free explanation of why 115 cloud search did not land."""
    res = cloud_res or {}
    stats = res.get("stats") or {}
    p_counts = res.get("provider_counts") or {}
    p_errors = res.get("provider_errors") or {}
    candidates = int(res.get("candidates") or 0)
    matched = int(res.get("matched") or 0)

    checked_keys = list(p_counts.keys()) or list(getattr(cfg, "enabled_providers", None) or [])
    checked_names = [_PROVIDER_ZH.get(k, str(k)) for k in checked_keys if k]
    src_txt = "/".join(checked_names) if checked_names else "当前数据源"

    reasons: List[str] = []
    if int(stats.get("quality_cam") or 0) > 0:
        reasons.append(f"{int(stats['quality_cam'])} 条枪版已拦截")
    if int(stats.get("quality_res") or 0) > 0:
        min_res = str(getattr(cfg, "mc_bridge_min_resolution", "") or "门槛")
        reasons.append(f"{int(stats['quality_res'])} 条画质低于 {min_res}")
    if int(stats.get("quality_sub") or 0) > 0:
        reasons.append(f"{int(stats['quality_sub'])} 条无中字/国语")
    paid_n = (
        int(stats.get("paid_skipped") or 0)
        + int(stats.get("paid_deferred_for_reclaim") or 0)
        + int(stats.get("paid_over_reclaim_cap") or 0)
    )
    if paid_n > 0:
        reasons.append(f"{paid_n} 条需积分解锁（当前仅用免费源）")
    dead_n = int(stats.get("dead_share_skipped") or 0) + int(stats.get("dead_share_marked") or 0)
    if dead_n > 0:
        reasons.append(f"{dead_n} 条分享链接已失效")
    non115_n = int(stats.get("non_115_skipped") or 0)
    if non115_n > 0:
        reasons.append(f"{non115_n} 条非 115 链接")
    mismatch_n = sum(
        int(v or 0)
        for k, v in stats.items()
        if k not in (
            "quality_cam", "quality_res", "quality_sub",
            "paid_skipped", "paid_deferred_for_reclaim", "paid_over_reclaim_cap",
            "dead_share_skipped", "dead_share_marked", "non_115_skipped",
            "re0_err", "transfer_transient_err", "need_cookie_115", "quality_score_reject",
            "prior_link_checked", "prior_link_landed", "prior_link_unchanged", "prior_link_available",
        )
    )
    if mismatch_n > 0:
        reasons.append(f"{mismatch_n} 条片名/年份/剧集不符")
    if int(stats.get("need_cookie_115") or 0) > 0:
        reasons.insert(0, "已找到免费 115 资源，但 /115open 需先在「系统与安全设置」扫码登录 115 才能转存")
    if int(stats.get("re0_err") or 0) > 0:
        reasons.append("影巢取链临时失败")
    if int(stats.get("transfer_transient_err") or 0) > 0:
        reasons.append("网盘转存临时异常")

    err_parts = [f"{_PROVIDER_ZH.get(k, k)}异常({v})" for k, v in p_errors.items() if v]
    err_suffix = f"；{'、'.join(err_parts[:2])}" if err_parts else ""

    if candidates == 0:
        if err_parts:
            return f"已查 {src_txt} 未搜到 115 资源{err_suffix}"
        return f"已查 {src_txt} 暂未搜到 115 资源（可能未上映或暂无分享）"
    if reasons:
        return f"已查 {src_txt} 搜到 {candidates} 条，过滤原因：{'、'.join(reasons[:4])}{err_suffix}"
    if matched > 0:
        return f"已查 {src_txt} 命中 {matched} 条，但转存未新增文件（可能目录已有或资源不完整）{err_suffix}"
    return f"已查 {src_txt} 搜到 {candidates} 条，均未达到免费转存条件{err_suffix}"

_CAM_RE = re.compile(
    r"(?<![a-z0-9])(?:hdcam|camrip|hdts|hdtc|telesync|telecine|dvdscr|cam|scr)(?![a-z0-9])"
    r"|(?:cam|ts|tc)版|枪版|抢先版|偷拍|尝鲜版",
    re.I,
)
_NO_SUB_RE = re.compile(
    r"无中字|无字幕|无字|無中字|無字幕|無字|生肉|纯英|純英|(?<![a-z0-9])(?:nosub|no[\s._-]?sub|raw)(?![a-z0-9])",
    re.I,
)
_CHS_SUB_RE = re.compile(
    r"中字|中文字幕|简繁|簡繁|简体|簡體|繁体|繁體|简中|繁中|中英|官中|双语|雙語|特效字幕"
    r"|内封中字|內封中字|内嵌中字|內嵌中字|国语|國語|国配|國配|粤语|粵語|国粤|國粵"
    r"|(?<![a-z0-9])(?:chs|cht|sc|tc|zh[\s._-]?cn|zh[\s._-]?tw|chinese)(?![a-z0-9])",
    re.I,
)
_RES_RANK = {"": 0, "720p": 1, "1080p": 2, "2160p": 3}
_RES_8K_RE = re.compile(r"(?<![a-z0-9])(?:4320p|8k|7680x4320)(?![a-z0-9])", re.I)
_RES_4K_RE = re.compile(r"(?<![a-z0-9])(?:2160p|4k|uhd|3840x2160)(?![a-z0-9])", re.I)
_RES_1080_RE = re.compile(r"(?<![a-z0-9])(?:1080p|1080i|1920x1080|fhd|remux)(?![a-z0-9])", re.I)
_RES_720_RE = re.compile(r"(?<![a-z0-9])(?:720p|1280x720)(?![a-z0-9])", re.I)

_DEAD_SHARE_ERR_RE = re.compile(
    r"分享已失效|分享链接已失效|分享已取消|分享不存在|链接已失效|链接不存在|访问码错误|提取码错误|分享被删除"
    r"|share\s*(?:expired|invalid|not\s*found|cancelled|deleted)|invalid\s*receive\s*code",
    re.I,
)
_TRANSIENT_ERR_RE = re.compile(
    r"超时|timeout|连接|connect|tls|ssl|429|限流|401|403|5\d\d|会话失效|重新扫码|挂载|cd2",
    re.I,
)


def _is_permanent_dead_share_error(exc: Exception) -> bool:
    """Only blacklist shares on definitive dead/invalid-share errors, never transient/CD2/session errors."""
    text = str(exc or "")
    if _TRANSIENT_ERR_RE.search(text):
        return False
    return bool(_DEAD_SHARE_ERR_RE.search(text))


def _detect_resolution_rank(title: str) -> int:
    s = str(title or "")
    if _RES_8K_RE.search(s):
        return 4
    if _RES_4K_RE.search(s):
        return 3
    if _RES_1080_RE.search(s):
        return 2
    if _RES_720_RE.search(s):
        return 1
    return 0


def _provider_priority_rank(cand: Any, cfg: PluginSettings) -> int:
    """Return candidate's best (lowest) priority index according to cfg.provider_order."""
    order = list(dict.fromkeys([*(getattr(cfg, "provider_order", None) or []), "pansou", "tg", "re0", "nullbr"]))
    rank_map = {str(name).strip().lower(): idx for idx, name in enumerate(order)}
    raw_sources = getattr(cand, "sources", None) or [getattr(cand, "source", "")]
    best = len(order)
    for src in raw_sources:
        base = str(src or "").strip().lower().split(":", 1)[0]
        if base in rank_map and rank_map[base] < best:
            best = rank_map[base]
    return best


_CHINESE_LANGS = frozenset({"zh", "cn", "zh-cn", "zh-tw", "zh-hk", "cmn", "yue", "wuu", "zho", "chi"})
_CHINESE_COUNTRIES = frozenset({"CN", "HK", "TW"})
_NON_ZH_SCRIPT_RE = re.compile(r"[\u3040-\u30ff\uac00-\ud7af]")


def _is_chinese_media(
    detail: Optional[Dict[str, Any]],
    title_details: Optional[Dict[str, Any]] = None,
    library_name: str = "",
) -> bool:
    """Detect whether a subscription is Chinese-language media (exempt from CJK subtitle tag gate)."""
    media = (detail or {}).get("media") or {}
    td = title_details or {}
    for src in (media, td):
        if not isinstance(src, dict):
            continue
        lang = str(src.get("original_language") or "").strip().lower()
        if lang:
            return lang in _CHINESE_LANGS or lang.startswith("zh-") or lang.startswith("zh_")

    for src in (media, td):
        if not isinstance(src, dict):
            continue
        raw_c = src.get("origin_countries") or src.get("origin_country") or []
        if isinstance(raw_c, str):
            try:
                raw_c = json.loads(raw_c)
            except Exception:
                raw_c = [raw_c]
        if isinstance(raw_c, (list, tuple, set)):
            codes = {str(x or "").strip().upper() for x in raw_c if str(x or "").strip()}
            if codes:
                return bool(codes <= _CHINESE_COUNTRIES)

    lib_l = str(library_name or "")
    if any(k in lib_l for k in ("华语", "国产", "国漫")):
        return True
    return False


def _passes_bridge_quality_gate(
    title: str,
    cfg: PluginSettings,
    *,
    is_chinese_media: bool = False,
) -> Tuple[bool, str]:
    """Enforce optional cloud-first quality gates so low-grade cloud shares never hijack PT."""
    text = str(title or "")
    if cfg.mc_bridge_reject_cam and _CAM_RE.search(text):
        return False, "quality_cam"
    min_rank = _RES_RANK.get(str(cfg.mc_bridge_min_resolution or "").lower(), 0)
    if min_rank > 0 and _detect_resolution_rank(text) < min_rank:
        return False, "quality_res"
    if cfg.mc_bridge_require_chinese_sub:
        if _NO_SUB_RE.search(text):
            return False, "quality_sub"
        if not is_chinese_media and not _CHS_SUB_RE.search(text):
            return False, "quality_sub"
    return True, ""


def _unwrap_ops(res: Any) -> Any:
    if isinstance(res, dict):
        for key in ("data", "items", "downloads"):
            if key in res and len(res) <= 5:
                return res[key]
    return res


def _today_iso_cn() -> str:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    return datetime.datetime.now(tz).date().isoformat()


def _detect_bridge_config_warnings(cfg: PluginSettings, effective_cookie: Optional[str] = None) -> List[Dict[str, str]]:
    """Detect actionable config blockers (e.g. /115open mount without 115 Cookie)."""
    warnings: List[Dict[str, str]] = []
    paths_blob = f"{getattr(cfg, 'staging_root', '') or ''} {getattr(cfg, 'cd2_root_map', '') or ''}".lower()
    if effective_cookie is None:
        effective_cookie = getattr(cfg, "cookie_115", "")
    if "/115open" in paths_blob and not str(effective_cookie or "").strip():
        warnings.append({
            "code": "need_cookie_115",
            "message": "检测到 CloudDrive2 使用 /115open 挂载且尚未扫码登录 115：网盘搜到免费资源后也无法直接转存，请先到「系统与安全设置」完成 115 App 扫码登录。",
            "action": "goto_115_qr",
        })
    return warnings


def _is_unreleased_movie(
    detail: Dict[str, Any],
    title_details: Optional[Dict[str, Any]] = None,
    today: Optional[str] = None,
) -> Tuple[bool, str]:
    """Return (True, plain_reason) when a movie subscription clearly has not been released yet."""
    media = detail.get("media") or {}
    if str(media.get("kind") or detail.get("kind") or "").lower() != "movie":
        return False, ""
    now_day = today or _today_iso_cn()
    cur_year = int(now_day[:4])

    for w in (detail.get("wanted") or []):
        if not isinstance(w, dict):
            continue
        air = str(w.get("air_date") or "").strip()[:10]
        if len(air) == 10 and air > now_day:
            return True, f"上映日期为 {air}"

    for src in (media, title_details or {}):
        if not isinstance(src, dict):
            continue
        rel = str(src.get("release_date") or "").strip()[:10]
        if len(rel) == 10 and rel > now_day:
            return True, f"上映日期为 {rel}"

    for src in (media, title_details or {}):
        if not isinstance(src, dict):
            continue
        st = str(src.get("status") or "").strip()
        if st.lower() in _UNRELEASED_STATUSES:
            return True, f"当前处于未上映状态（{st}）"

    yr_raw = media.get("year") or (title_details or {}).get("year")
    try:
        yr = int(yr_raw) if yr_raw else 0
    except (TypeError, ValueError):
        yr = 0
    if yr > cur_year:
        return True, f"预计 {yr} 年上映"
    return False, ""


def _parse_mc_wanted(detail: Dict[str, Any], kind: str) -> Dict[str, Any]:
    """Classify MovieClaw subscription wanted items into missing / in_flight / imported."""
    wanted = detail.get("wanted") or []
    today = _today_iso_cn()
    missing_by_season: Dict[int, List[int]] = {}
    in_flight_by_season: Dict[int, List[int]] = {}
    in_flight_count = 0
    imported_count = 0
    total_count = 0
    movie_missing = False
    movie_in_flight = False

    for w in wanted:
        if not isinstance(w, dict):
            continue
        total_count += 1
        st = str(w.get("status") or "").lower()
        if st == "imported":
            imported_count += 1
            continue
        if st in ("grabbed", "downloaded"):
            in_flight_count += 1
            if kind == "movie":
                movie_in_flight = True
            else:
                sn = int(w.get("season_number") or 1)
                ep = int(w.get("episode_number") or 0)
                if ep > 0:
                    in_flight_by_season.setdefault(sn, []).append(ep)
            continue
        if st == "wanted":
            air = str(w.get("air_date") or "").strip()[:10]
            if kind != "movie" and air and len(air) == 10 and air > today:
                continue
            if kind == "movie":
                movie_missing = True
            else:
                sn = int(w.get("season_number") or 1)
                ep = int(w.get("episode_number") or 0)
                if ep > 0:
                    missing_by_season.setdefault(sn, []).append(ep)

    for sn in list(missing_by_season):
        missing_by_season[sn] = sorted(set(missing_by_season[sn]))
    for sn in list(in_flight_by_season):
        in_flight_by_season[sn] = sorted(set(in_flight_by_season[sn]))

    return {
        "total": total_count,
        "imported": imported_count,
        "in_flight": in_flight_count,
        "movie_missing": movie_missing,
        "movie_in_flight": movie_in_flight,
        "missing_by_season": missing_by_season,
        "in_flight_by_season": in_flight_by_season,
        "missing_count": (1 if movie_missing else 0) if kind == "movie" else sum(len(v) for v in missing_by_season.values()),
    }


def _reclaim_cooldown_seconds(cfg: PluginSettings, consecutive_misses: int) -> int:
    """Exponential backoff for repeated cloud misses (capped at 24h) to avoid rate-limit storms."""
    base = max(300, int(cfg.mc_bridge_pt_reclaim_minutes) * 60)
    extra = max(0, int(consecutive_misses) - 1)
    factor = 2 ** min(4, extra)
    return min(86400, base * factor)


def _has_healthy_active_download(downloads: Optional[List[Dict[str, Any]]]) -> bool:
    """Fail-closed: None (query failed) or any non-stuck active download yields to PT."""
    if downloads is None:
        return True
    if not isinstance(downloads, list):
        return True
    for d in downloads:
        if not isinstance(d, dict):
            continue
        st = str(d.get("status") or d.get("state") or "").strip().lower()
        if not st or st not in _ACTIVE_DL_STUCK:
            return True
    return False


class MCBridgeMixin:
    """Mixin on SubEngine implementing MovieClaw native subscription smart routing."""

    def _mc_lock(self, mc_sub_id: int) -> asyncio.Lock:
        key = f"mc_bridge:{int(mc_sub_id)}"
        lock = self.sub_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self.sub_locks[key] = lock
        return lock

    def _mc_ops_capabilities(self) -> Dict[str, bool]:
        allowed_fn = getattr(self.ops, "allowed", None)
        if callable(allowed_fn):
            return {op: bool(allowed_fn(op)) for op in MC_BRIDGE_OPS}
        return {op: True for op in MC_BRIDGE_OPS}

    async def _load_mc_bridge_blob_unlocked(self) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, int]]:
        raw = await self.store.get(KEY_MC_BRIDGE, default={}) or {}
        if not isinstance(raw, dict):
            return {}, {}
        recs = raw.get("records") if "records" in raw else raw
        clean_recs = {str(k): dict(v) for k, v in recs.items() if isinstance(v, dict)} if isinstance(recs, dict) else {}
        raw_metrics = raw.get("metrics") if isinstance(raw.get("metrics"), dict) else {}
        metrics = {
            "saved_files": int(raw_metrics.get("saved_files") or 0),
            "saved_bytes": int(raw_metrics.get("saved_bytes") or 0),
            "dead_shares_skipped": int(raw_metrics.get("dead_shares_skipped") or 0),
            "auto_rescans": int(raw_metrics.get("auto_rescans") or 0),
            "cloud_upgrades": int(raw_metrics.get("cloud_upgrades") or 0),
        }
        return clean_recs, metrics

    async def _load_mc_bridge_records_unlocked(self) -> Dict[str, Dict[str, Any]]:
        recs, _ = await self._load_mc_bridge_blob_unlocked()
        return recs

    async def _load_mc_bridge_metrics(self) -> Dict[str, int]:
        async with self._store_lock:
            _, metrics = await self._load_mc_bridge_blob_unlocked()
            return metrics

    async def _bump_mc_metrics(self, **deltas: int) -> Dict[str, int]:
        async with self._store_lock:
            recs, metrics = await self._load_mc_bridge_blob_unlocked()
            for k, v in deltas.items():
                if k in metrics and int(v):
                    metrics[k] = max(0, int(metrics[k]) + int(v))
            await self._save_mc_bridge_records_unlocked(recs, metrics=metrics)
            return metrics

    async def _load_mc_bridge_records(self) -> Dict[str, Dict[str, Any]]:
        async with self._store_lock:
            return await self._load_mc_bridge_records_unlocked()

    async def _save_mc_bridge_records_unlocked(
        self, records: Dict[str, Dict[str, Any]], *, metrics: Optional[Dict[str, int]] = None
    ) -> None:
        if metrics is None:
            _, metrics = await self._load_mc_bridge_blob_unlocked()
        cleaned: Dict[str, Dict[str, Any]] = {}
        for k, v in records.items():
            if not isinstance(v, dict):
                continue
            item = dict(v)
            if isinstance(item.get("last_reason"), str) and len(item["last_reason"]) > 120:
                item["last_reason"] = item["last_reason"][:120]
            cleaned[str(k)] = item

        def _prune_key(kv):
            rec = kv[1]
            # Never prune a paused_by_plugin record before others.
            if rec.get("paused_by_plugin"):
                return (3, float(rec.get("updated_at") or 0))
            if rec.get("state") in ("completed", "exempt"):
                return (0, float(rec.get("updated_at") or 0))
            return (1, float(rec.get("updated_at") or 0))

        if len(cleaned) > _MAX_BRIDGE_RECORDS:
            ranked = sorted(cleaned.items(), key=_prune_key)
            for key, _ in ranked[: len(cleaned) - _MAX_BRIDGE_RECORDS]:
                cleaned.pop(key, None)

        payload = {"records": cleaned, "metrics": metrics, "updated_at": int(time.time())}
        while cleaned and len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) > _MAX_BRIDGE_BYTES:
            oldest = min(cleaned.items(), key=_prune_key)[0]
            cleaned.pop(oldest, None)
            payload = {"records": cleaned, "metrics": metrics, "updated_at": int(time.time())}

        await self.store.set(KEY_MC_BRIDGE, payload, secret=False)

    async def _load_dead_shares(self) -> Dict[str, Dict[str, Any]]:
        async with self._store_lock:
            raw = await self.store.get(KEY_MC_DEAD_SHARES, default={}) or {}
            if not isinstance(raw, dict):
                return {}
            now = time.time()
            return {
                str(code): dict(meta)
                for code, meta in raw.items()
                if isinstance(meta, dict) and (now - float(meta.get("ts") or 0)) < _DEAD_SHARE_TTL_SECONDS
            }

    async def _mark_dead_share(self, share_code: str, reason: str) -> None:
        code = str(share_code or "").strip()
        if not code:
            return
        async with self._store_lock:
            raw = await self.store.get(KEY_MC_DEAD_SHARES, default={}) or {}
            now = time.time()
            active = {
                str(k): dict(v)
                for k, v in (raw.items() if isinstance(raw, dict) else [])
                if isinstance(v, dict) and (now - float(v.get("ts") or 0)) < _DEAD_SHARE_TTL_SECONDS
            }
            active[code] = {"ts": int(now), "reason": str(reason or "invalid")[:60]}
            if len(active) > _MAX_DEAD_SHARES:
                oldest = sorted(active.items(), key=lambda kv: float(kv[1].get("ts") or 0))
                for k, _ in oldest[: len(active) - _MAX_DEAD_SHARES]:
                    active.pop(k, None)
            while active and len(json.dumps(active, ensure_ascii=False).encode("utf-8")) > _MAX_DEAD_SHARES_BYTES:
                oldest_k = min(active.items(), key=lambda kv: float(kv[1].get("ts") or 0))[0]
                active.pop(oldest_k, None)
            await self.store.set(KEY_MC_DEAD_SHARES, active, secret=False)

    async def _save_mc_bridge_records(self, records: Dict[str, Dict[str, Any]]) -> None:
        async with self._store_lock:
            await self._save_mc_bridge_records_unlocked(records)

    async def _update_mc_record(self, mc_sub_id: int, patch: Dict[str, Any]) -> Dict[str, Any]:
        async with self._store_lock:
            records = await self._load_mc_bridge_records_unlocked()
            sid = str(int(mc_sub_id))
            rec = dict(records.get(sid) or {})
            rec.update(patch)
            rec["mc_sub_id"] = int(mc_sub_id)
            rec["updated_at"] = int(time.time())
            records[sid] = rec
            await self._save_mc_bridge_records_unlocked(records)
            return rec

    async def _load_mc_saved_shares_unlocked(self) -> Dict[str, List[Dict[str, Any]]]:
        raw = await self.store.get(KEY_MC_BRIDGE_SHARES, default={}) or {}
        if not isinstance(raw, dict):
            return {}
        out: Dict[str, List[Dict[str, Any]]] = {}
        for k, v in raw.items():
            if not isinstance(v, list):
                continue
            items = [dict(x) for x in v if isinstance(x, dict) and str(x.get("code") or "").strip() and str(x.get("url") or "").strip()]
            if items:
                out[str(k)] = items[:_MAX_SAVED_SHARES_PER_SUB]
        return out

    async def _save_mc_saved_shares_unlocked(self, data: Dict[str, List[Dict[str, Any]]]) -> None:
        cleaned: Dict[str, List[Dict[str, Any]]] = {}
        for k, items in data.items():
            if not isinstance(items, list):
                continue
            valid = [dict(x) for x in items if isinstance(x, dict) and str(x.get("code") or "").strip() and str(x.get("url") or "").strip()]
            if valid:
                cleaned[str(k)] = valid[:_MAX_SAVED_SHARES_PER_SUB]

        def _oldest_sub_key(kv):
            ts = max((int(it.get("updated_at") or 0) for it in kv[1]), default=0)
            return (ts, kv[0])

        if len(cleaned) > _MAX_BRIDGE_RECORDS:
            ranked = sorted(cleaned.items(), key=_oldest_sub_key)
            for k, _ in ranked[: len(cleaned) - _MAX_BRIDGE_RECORDS]:
                cleaned.pop(k, None)
        while cleaned and len(json.dumps(cleaned, ensure_ascii=False).encode("utf-8")) > _MAX_SAVED_SHARES_BYTES:
            oldest_k = min(cleaned.items(), key=_oldest_sub_key)[0]
            cleaned.pop(oldest_k, None)
        await self.store.set(KEY_MC_BRIDGE_SHARES, cleaned, secret=True)

    async def _get_mc_saved_shares(self, mc_sub_id: int, *, season: Optional[int] = None) -> List[Dict[str, Any]]:
        if not mc_sub_id:
            return []
        async with self._store_lock:
            all_shares = await self._load_mc_saved_shares_unlocked()
            items = list(all_shares.get(str(int(mc_sub_id))) or [])
        if season is None:
            return items
        matched: List[Dict[str, Any]] = []
        fallback: List[Dict[str, Any]] = []
        for it in items:
            s_val = it.get("season")
            if s_val is None or int(s_val or 0) in (0, int(season)):
                matched.append(it)
            else:
                fallback.append(it)
        return matched

    async def _remember_mc_saved_share(
        self,
        mc_sub_id: int,
        *,
        code: str,
        url: str,
        password: str = "",
        source: str = "",
        season: int = 1,
        share_progress: Optional[Dict[str, Any]] = None,
        bump_front: bool = True,
    ) -> None:
        code_s = str(code or "").strip()
        url_s = str(url or "").strip().split("?")[0].split("#")[0]
        if not mc_sub_id or not code_s or not url_s:
            return
        sid = str(int(mc_sub_id))
        now_ts = int(time.time())
        async with self._store_lock:
            all_shares = await self._load_mc_saved_shares_unlocked()
            items = list(all_shares.get(sid) or [])
            existing = next((it for it in items if str(it.get("code") or "") == code_s), None)
            entry: Dict[str, Any] = {
                "code": code_s,
                "url": url_s,
                "password": str(password or (existing or {}).get("password") or "").strip(),
                "source": str(source or (existing or {}).get("source") or "prior_link").strip().split(":", 1)[0],
                "season": int(season or (existing or {}).get("season") or 1),
                "updated_at": now_ts if bump_front else int((existing or {}).get("updated_at") or now_ts),
            }
            if isinstance(share_progress, dict) and share_progress:
                entry["share_progress"] = dict(share_progress)
            elif isinstance((existing or {}).get("share_progress"), dict):
                entry["share_progress"] = dict(existing["share_progress"])
            if bump_front:
                items = [entry] + [it for it in items if str(it.get("code") or "") != code_s]
            else:
                replaced = False
                new_items = []
                for it in items:
                    if str(it.get("code") or "") == code_s:
                        new_items.append(entry)
                        replaced = True
                    else:
                        new_items.append(it)
                if not replaced:
                    new_items.append(entry)
                items = new_items
            all_shares[sid] = items[:_MAX_SAVED_SHARES_PER_SUB]
            await self._save_mc_saved_shares_unlocked(all_shares)

    async def _forget_mc_saved_share(self, mc_sub_id: int, code: str) -> None:
        code_s = str(code or "").strip()
        if not mc_sub_id or not code_s:
            return
        sid = str(int(mc_sub_id))
        async with self._store_lock:
            all_shares = await self._load_mc_saved_shares_unlocked()
            items = all_shares.get(sid)
            if not items:
                return
            kept = [it for it in items if str(it.get("code") or "") != code_s]
            if len(kept) == len(items):
                return
            if kept:
                all_shares[sid] = kept
            else:
                all_shares.pop(sid, None)
            await self._save_mc_saved_shares_unlocked(all_shares)

    async def _delete_mc_record(self, mc_sub_id: int) -> bool:
        async with self._store_lock:
            records = await self._load_mc_bridge_records_unlocked()
            sid = str(int(mc_sub_id))
            removed = sid in records
            if removed:
                records.pop(sid, None)
                await self._save_mc_bridge_records_unlocked(records)
            all_shares = await self._load_mc_saved_shares_unlocked()
            if sid in all_shares:
                all_shares.pop(sid, None)
                await self._save_mc_saved_shares_unlocked(all_shares)
                removed = True
            return removed

    @staticmethod
    def is_mc_sub_in_scope(mc_sub: Dict[str, Any], cfg: PluginSettings) -> Tuple[bool, str]:
        mc_id = int(mc_sub.get("id") or 0)
        media = mc_sub.get("media") or {}
        kind = str(media.get("kind") or mc_sub.get("kind") or "tv").lower()
        if mc_id in set(cfg.mc_bridge_excluded_ids or []):
            return False, "已手动豁免"
        scope = cfg.mc_bridge_scope
        if scope == "selected":
            if mc_id in set(cfg.mc_bridge_selected_ids or []):
                return True, "指定接管"
            return False, "不在指定接管清单"
        if scope == "kind":
            if mc_id in set(cfg.mc_bridge_selected_ids or []):
                return True, "手动指定接管"
            if kind in set(cfg.mc_bridge_kinds or []):
                return True, f"按类型接管({kind})"
            return False, f"类型 {kind} 未启用接管"
        return True, "全部接管"

    async def _fetch_mc_subscriptions(self) -> List[Dict[str, Any]]:
        res = await self.ops.call("subscriptions.list", {})
        data = _unwrap_ops(res)
        return data if isinstance(data, list) else []

    async def _fetch_mc_detail(self, mc_sub_id: int) -> Dict[str, Any]:
        res = await self.ops.call("subscriptions.get", {"subscription_id": int(mc_sub_id)})
        data = _unwrap_ops(res)
        return data if isinstance(data, dict) else {}

    async def _fetch_mc_active_downloads(self, mc_sub_id: int) -> Optional[List[Dict[str, Any]]]:
        """Return list of active downloads, or None on error (fail-closed)."""
        try:
            res = await self.ops.call("subscriptions.list-active-downloads", {"subscription_id": int(mc_sub_id)})
            data = _unwrap_ops(res)
            return data if isinstance(data, list) else None
        except Exception as exc:
            self.log.warning("查询 MC 订阅 #%s 在途下载失败（保守让路）: %s", mc_sub_id, safe_error(exc))
            return None

    async def _set_mc_tracking_state(self, mc_sub_id: int, state: str) -> bool:
        try:
            await self.ops.call(
                "subscriptions.set-tracking-state",
                {"subscription_id": int(mc_sub_id), "state": state},
            )
            return True
        except Exception as exc:
            self.log.warning("MC 订阅 #%s 切换状态(%s)失败: %s", mc_sub_id, state, safe_error(exc))
            return False

    async def _kick_mc_pt_search(self, mc_sub_id: int) -> bool:
        try:
            await self.ops.call("subscriptions.search-missing-resources", {"subscription_id": int(mc_sub_id)})
            return True
        except Exception:
            return False

    async def get_mc_bridge_state(self) -> Dict[str, Any]:
        cfg = await self.get_settings()
        caps = self._mc_ops_capabilities()
        records = await self._load_mc_bridge_records()
        metrics = await self._load_mc_bridge_metrics()
        dead_shares = await self._load_dead_shares()
        ops_ready = all(caps.values())
        mc_subs: List[Dict[str, Any]] = []
        fetch_error = ""
        if caps.get("subscriptions.list"):
            try:
                mc_subs = await self._fetch_mc_subscriptions()
            except Exception as exc:
                fetch_error = safe_error(exc)
        else:
            fetch_error = "缺少宿主权限 subscriptions.list，请在插件权限中批准"

        now = time.time()
        reclaim_sec = int(cfg.mc_bridge_pt_reclaim_minutes) * 60
        items: List[Dict[str, Any]] = []
        summary = {
            "total": 0,
            "in_scope": 0,
            "cloud_landed": 0,
            "cloud_reclaimed": 0,
            "pt_fallback": 0,
            "pt_downloading": 0,
            "pending": 0,
            "unreleased": 0,
            "completed": 0,
            "exempt": 0,
            "paused_user": 0,
        }

        for ms in mc_subs:
            mc_id = int(ms.get("id") or 0)
            media = ms.get("media") or {}
            progress = ms.get("progress") or {}
            mc_status = str(ms.get("status") or "active").lower()
            in_scope, scope_reason = self.is_mc_sub_in_scope(ms, cfg)
            rec = records.get(str(mc_id)) or {}

            if mc_status == "completed":
                cls = "completed"
            elif mc_status == "paused" and not rec.get("paused_by_plugin"):
                cls = "paused_user"
            elif not in_scope:
                cls = "exempt"
            elif rec.get("state") in MC_CLASS_LABELS:
                cls = str(rec["state"])
            else:
                cls = "pending"

            pt_since = float(rec.get("pt_fallback_since") or 0)
            reclaim_left_min = 0
            if cls == "pt_fallback" and pt_since > 0:
                cd_sec = _reclaim_cooldown_seconds(cfg, int(rec.get("consecutive_misses") or 1))
                reclaim_left_min = max(0, int((pt_since + cd_sec - now + 59) // 60))

            summary["total"] += 1
            if in_scope:
                summary["in_scope"] += 1
            if cls in summary:
                summary[cls] += 1

            items.append({
                "mc_sub_id": mc_id,
                "title": str(media.get("title") or ""),
                "year": media.get("year") or "",
                "kind": str(media.get("kind") or "tv"),
                "tmdb_id": media.get("tmdb_id"),
                "poster_url": media.get("poster_url") or "",
                "mc_status": mc_status,
                "library_id": ms.get("library_id"),
                "selected_seasons": ms.get("selected_seasons") or [],
                "progress": progress,
                "in_scope": in_scope,
                "scope_reason": scope_reason,
                "smart_class": cls,
                "smart_label": MC_CLASS_LABELS.get(cls, cls),
                "pipeline_stage": (
                    "mc_imported"
                    if (mc_status == "completed" or (rec.get("pipeline_stage") == "115_saved" and int(progress.get("imported") or 0) > int(rec.get("imported_before_land") or 0)))
                    else str(rec.get("pipeline_stage") or "")
                ),
                "pipeline_label": PIPELINE_LABELS.get(
                    "mc_imported"
                    if (mc_status == "completed" or (rec.get("pipeline_stage") == "115_saved" and int(progress.get("imported") or 0) > int(rec.get("imported_before_land") or 0)))
                    else str(rec.get("pipeline_stage") or ""),
                    "",
                ),
                "last_reason": str(rec.get("last_reason") or ""),
                "last_checked_at": int(rec.get("last_checked_at") or 0),
                "pt_fallback_since": int(pt_since),
                "reclaim_left_minutes": reclaim_left_min,
                "cloud_landed_count": int(rec.get("cloud_landed_count") or 0),
                "cloud_reclaim_count": int(rec.get("cloud_reclaim_count") or 0),
                "cloud_upgrade_count": int(rec.get("cloud_upgrade_count") or 0),
                "best_res_rank": int(rec.get("best_res_rank") or 0),
                "upgrade_done": bool(rec.get("upgrade_done")),
                "paused_by_plugin": bool(rec.get("paused_by_plugin")),
                "consecutive_misses": int(rec.get("consecutive_misses") or 0),
            })

        order_rank = {
            "cloud_reclaimed": 0,
            "cloud_landed": 1,
            "pt_fallback": 2,
            "pending": 3,
            "pt_downloading": 4,
            "unreleased": 5,
            "paused_user": 6,
            "exempt": 7,
            "completed": 8,
        }
        items.sort(key=lambda x: (order_rank.get(x["smart_class"], 9), -int(x["last_checked_at"]), x["mc_sub_id"]))

        return {
            "enabled": cfg.mc_bridge_enabled,
            "scope": cfg.mc_bridge_scope,
            "kinds": cfg.mc_bridge_kinds,
            "selected_ids": cfg.mc_bridge_selected_ids,
            "excluded_ids": cfg.mc_bridge_excluded_ids,
            "pt_reclaim_minutes": cfg.mc_bridge_pt_reclaim_minutes,
            "batch_limit": cfg.mc_bridge_batch_limit,
            "auto_pause_pt": cfg.mc_bridge_auto_pause_pt,
            "min_resolution": cfg.mc_bridge_min_resolution,
            "require_chinese_sub": cfg.mc_bridge_require_chinese_sub,
            "reject_cam": cfg.mc_bridge_reject_cam,
            "first_check_allow_paid": cfg.mc_bridge_first_check_allow_paid,
            "reclaim_allow_paid": cfg.mc_bridge_reclaim_allow_paid,
            "reclaim_max_points": cfg.mc_bridge_reclaim_max_points,
            "notify": cfg.mc_bridge_notify,
            "upgrade_enabled": cfg.mc_bridge_upgrade_enabled,
            "upgrade_target": cfg.mc_bridge_upgrade_target,
            "re0_unlock_mode": cfg.re0_unlock_mode,
            "ops_ready": ops_ready,
            "capabilities": caps,
            "fetch_error": fetch_error,
            "config_warnings": _detect_bridge_config_warnings(cfg, effective_cookie=self.effective_cookie_115(cfg)),
            "metrics": metrics,
            "dead_shares_count": len(dead_shares),
            "summary": summary,
            "items": items,
        }

    def _build_virtual_sub(
        self,
        detail: Dict[str, Any],
        season: int,
        target_episodes: List[int],
        is_anime: bool,
    ) -> Dict[str, Any]:
        media = detail.get("media") or {}
        kind = str(media.get("kind") or "tv").lower()
        title = str(media.get("title") or "").strip()
        return {
            "id": f"mc_{int(detail.get('id') or 0)}",
            "title": title,
            "original_title": str(media.get("original_title") or ""),
            "english_title": str(media.get("english_title") or ""),
            "year": str(media.get("year") or ""),
            "kind": kind,
            "tmdb_id": media.get("tmdb_id"),
            "is_anime": is_anime,
            "has_homonym_conflict": False,
            "mode": "search",
            "season": int(season),
            "total_episodes": max(target_episodes) if target_episodes else 0,
            "target_episodes": list(target_episodes),
            "allow_multi_season": False,
            "library_id": detail.get("library_id"),
            "best_version": False,
            "status": "active",
            "landed_episodes": [],
            "landed_files": [],
            "landed_episode_meta": {},
            "tried_urls": [],
            "provider_errors": {},
            "include_keywords": [],
            "exclude_keywords": [],
        }

    async def _try_cloud_for_mc(
        self,
        detail: Dict[str, Any],
        parsed_wanted: Dict[str, Any],
        cfg: PluginSettings,
        *,
        dry_run: bool = False,
        include_in_flight: bool = False,
        is_reclaim_attempt: bool = False,
    ) -> Dict[str, Any]:
        """Run existing 4-defense cloud search + free 115 transfer for one MC subscription."""
        media = detail.get("media") or {}
        kind = str(media.get("kind") or "tv").lower()
        tmdb_id = media.get("tmdb_id")
        is_anime = False
        td: Optional[Dict[str, Any]] = None
        if tmdb_id:
            try:
                td = await self._fetch_title_details_cached(f"tmdb:{kind}:{int(tmdb_id)}")
                is_anime = _is_anime_from_genres(td.get("genres"), td.get("genre_ids"))
            except Exception:
                td = None
                is_anime = False

        if kind == "movie":
            need_movie = parsed_wanted["movie_missing"] or (include_in_flight and parsed_wanted["movie_in_flight"])
            season_plan: List[Tuple[int, List[int]]] = [(1, [])] if need_movie else []
        else:
            merged_by_season: Dict[int, set] = {
                sn: set(eps) for sn, eps in parsed_wanted["missing_by_season"].items()
            }
            if include_in_flight:
                for sn, eps in parsed_wanted.get("in_flight_by_season", {}).items():
                    merged_by_season.setdefault(sn, set()).update(eps)
            season_plan = [(sn, sorted(eps)) for sn, eps in sorted(merged_by_season.items()) if eps]

        if not season_plan:
            return {"landed": [], "candidates": 0, "matched": 0, "remaining_missing": 0, "reason": "无待补缺失集"}

        cd2 = None if dry_run else self._make_cd2(cfg)
        http, own_http = await self._http()
        dead_shares = await self._load_dead_shares()
        total_landed: List[str] = []
        total_landed_bytes = 0
        max_landed_res_rank = 0
        last_scan_target: Optional[Dict[str, Any]] = None
        total_candidates = 0
        total_matched = 0
        dead_skipped = 0
        stats: Dict[str, int] = {}
        provider_counts: Dict[str, int] = {}
        provider_errors: Dict[str, str] = {}
        paid_attempted = False
        try:
            quota_left = int(cfg.max_transfer_per_sync or 10)
            mc_id_int = int(detail.get("id") or 0)
            for season, missing_eps in season_plan:
                if quota_left <= 0:
                    break
                virt = self._build_virtual_sub(detail, season, missing_eps, is_anime)
                target_info = await self.resolve_target_paths(virt, cfg, allow_missing_root=dry_run)
                is_chinese = _is_chinese_media(detail, td, str(target_info.get("library_name") or ""))
                resolved_codes: set = set()
                expected_codes = {f"S{season:02d}E{ep:02d}" for ep in missing_eps}

                # Step 0 (TV incremental fast-path): check previously succeeded 115 share links FIRST!
                # If all missing episodes are fulfilled from prior links, skip external TG/PanSou/RE0 search completely.
                if kind == "tv" and mc_id_int > 0:
                    prior_links = await self._get_mc_saved_shares(mc_id_int, season=season)
                    live_prior = [pl for pl in prior_links if str(pl.get("code") or "") not in dead_shares]
                    if live_prior:
                        stats["prior_link_available"] = stats.get("prior_link_available", 0) + len(live_prior)
                    if not dry_run and live_prior:
                        season_satisfied = False
                        for plink in live_prior:
                            if quota_left <= 0:
                                break
                            pcode = str(plink.get("code") or "").strip()
                            purl = str(plink.get("url") or "").strip()
                            ppwd = str(plink.get("password") or "").strip()
                            psrc = str(plink.get("source") or "prior_link").strip()
                            if not pcode or not purl or pcode in resolved_codes or pcode in dead_shares:
                                continue
                            resolved_codes.add(pcode)
                            stats["prior_link_checked"] = stats.get("prior_link_checked", 0) + 1
                            prev_prog = plink.get("share_progress")
                            if isinstance(prev_prog, dict) and prev_prog:
                                virt.setdefault("share_progress", {})[pcode] = dict(prev_prog)
                            try:
                                pres = await self._transfer_share_link(
                                    cd2,
                                    http,
                                    virt,
                                    purl,
                                    ppwd,
                                    target_info,
                                    cfg,
                                    use_snap_precheck=True,
                                    verify_snap_content=True,
                                    source=psrc,
                                    stats=stats,
                                    remaining_quota=quota_left,
                                )
                            except Exception as exc:
                                if _is_permanent_dead_share_error(exc):
                                    await self._mark_dead_share(pcode, diag_message(exc))
                                    await self._forget_mc_saved_share(mc_id_int, pcode)
                                    dead_shares[pcode] = {"ts": int(time.time()), "reason": "dead_share"}
                                    stats["dead_share_marked"] = stats.get("dead_share_marked", 0) + 1
                                    continue
                                err_txt = safe_error(exc)
                                self.log.warning("MC 桥接 #%s 旧链预检临时异常（继续搜新源）: %s", detail.get("id"), err_txt)
                                if "/115open" in err_txt.lower() and "cookie" in err_txt.lower():
                                    stats["need_cookie_115"] = stats.get("need_cookie_115", 0) + 1
                                else:
                                    stats["transfer_transient_err"] = stats.get("transfer_transient_err", 0) + 1
                                break
                            pgot = pres.get("landed") or []
                            new_prog = (virt.get("share_progress") or {}).get(pcode)
                            if not pgot:
                                p_reason = str(pres.get("reason") or "")
                                if p_reason in ("share_invalid", "share_expired", "share_not_found"):
                                    await self._mark_dead_share(pcode, p_reason)
                                    await self._forget_mc_saved_share(mc_id_int, pcode)
                                    dead_shares[pcode] = {"ts": int(time.time()), "reason": p_reason}
                                    stats["dead_share_marked"] = stats.get("dead_share_marked", 0) + 1
                                elif p_reason == "share_unchanged":
                                    stats["prior_link_unchanged"] = stats.get("prior_link_unchanged", 0) + 1
                                elif isinstance(new_prog, dict) and new_prog:
                                    await self._remember_mc_saved_share(
                                        mc_id_int,
                                        code=pcode,
                                        url=purl,
                                        password=ppwd,
                                        source=psrc,
                                        season=season,
                                        share_progress=new_prog,
                                        bump_front=False,
                                    )
                                continue
                            total_landed.extend(pgot)
                            total_landed_bytes += int(pres.get("landed_bytes") or 0)
                            stats["prior_link_landed"] = stats.get("prior_link_landed", 0) + len(pgot)
                            if isinstance(pres.get("scan_target"), dict):
                                last_scan_target = pres["scan_target"]
                            quota_left = max(0, quota_left - len(pgot))
                            await self._remember_mc_saved_share(
                                mc_id_int,
                                code=pcode,
                                url=purl,
                                password=ppwd,
                                source=psrc,
                                season=season,
                                share_progress=new_prog if isinstance(new_prog, dict) else None,
                                bump_front=True,
                            )
                            if expected_codes and expected_codes <= set(virt.get("landed_episodes") or []):
                                season_satisfied = True
                                break
                        if season_satisfied or quota_left <= 0:
                            continue
                        landed_so_far = set(virt.get("landed_episodes") or [])
                        if landed_so_far:
                            rem_eps = [ep for ep in missing_eps if f"S{season:02d}E{ep:02d}" not in landed_so_far]
                            if not rem_eps:
                                continue
                            virt["target_episodes"] = rem_eps
                            expected_codes = {f"S{season:02d}E{ep:02d}" for ep in rem_eps}

                raw_candidates = await self._discover_candidates(http, virt, cfg, readonly=dry_run)
                for pk, pv in (virt.get("provider_counts") or {}).items():
                    provider_counts[pk] = provider_counts.get(pk, 0) + int(pv or 0)
                for pk, pv in (virt.get("provider_errors") or {}).items():
                    if pv and pk not in provider_errors:
                        provider_errors[pk] = str(pv)
                total_candidates += len(raw_candidates)

                scored: List[Tuple[int, int, int, int, Any]] = []
                for cand in raw_candidates:
                    if cand.link_type != "115":
                        stats["non_115_skipped"] = stats.get("non_115_skipped", 0) + 1
                        continue
                    if cand.source in ("re0", "nullbr") and not cand.title.strip():
                        continue
                    cand_fee = getattr(cand, "fee", "free")
                    if cand_fee in ("unknown", "pending"):
                        continue
                    paid = cand_fee == "locked"
                    if paid:
                        # Strictly require global auto_unlock_with_budget AND matching bridge opt-in.
                        if cfg.re0_unlock_mode != "auto_unlock_with_budget" or not (
                            cfg.mc_bridge_first_check_allow_paid or cfg.mc_bridge_reclaim_allow_paid
                        ):
                            stats["paid_skipped"] = stats.get("paid_skipped", 0) + 1
                            continue
                        if not is_reclaim_attempt and not cfg.mc_bridge_first_check_allow_paid:
                            stats["paid_deferred_for_reclaim"] = stats.get("paid_deferred_for_reclaim", 0) + 1
                            continue
                        if is_reclaim_attempt and not cfg.mc_bridge_reclaim_allow_paid:
                            stats["paid_skipped"] = stats.get("paid_skipped", 0) + 1
                            continue
                        pts = getattr(cand, "points", None)
                        cap = min(int(cfg.mc_bridge_reclaim_max_points or 0), int(cfg.re0_max_points_per_unlock or 0))
                        if cap <= 0 or pts is None or int(pts) > cap:
                            stats["paid_over_reclaim_cap"] = stats.get("paid_over_reclaim_cap", 0) + 1
                            continue
                    ok_match, reason, bonus = self._match(virt, cand.title, source=cand.source)
                    if not ok_match:
                        stats[reason] = stats.get(reason, 0) + 1
                        continue
                    gate_ok, gate_reason = _passes_bridge_quality_gate(
                        cand.title, cfg, is_chinese_media=is_chinese
                    )
                    if not gate_ok:
                        stats[gate_reason] = stats.get(gate_reason, 0) + 1
                        continue
                    q_ok, q_score, _ = score_media_quality(
                        cand.title,
                        strict=paid or not cand.url,
                        prefer_resolution=cfg.prefer_resolution,
                        prefer_source=cfg.prefer_source,
                        prefer_chinese_sub=cfg.prefer_chinese_sub,
                    )
                    if not q_ok:
                        stats["quality_score_reject"] = stats.get("quality_score_reject", 0) + 1
                        continue
                    p_rank = _provider_priority_rank(cand, cfg)
                    pts_sort = int(getattr(cand, "points", 0) or 0) if paid else 0
                    scored.append((1 if paid else 0, p_rank, -(bonus + q_score), pts_sort, cand))

                scored.sort(key=lambda x: (x[0], x[1], x[2], x[3]))
                total_matched += len(scored)
                if dry_run or not scored:
                    continue

                re0 = Re0(self, http, cfg)
                resolve_left = RE0_MAX_RESOLVES_PER_CHECK
                cloud_keys = None
                for _, _, _, _, cand in scored:
                    if quota_left <= 0:
                        break
                    if not cand.url:
                        if cand.source != "re0" or not getattr(cand, "slug", ""):
                            continue
                        paid = getattr(cand, "fee", "free") == "locked"
                        if paid and (paid_attempted or total_landed):
                            continue
                        if resolve_left <= 0:
                            continue
                        if cloud_keys is None:
                            baseline = await self._scan_cloud_baseline(
                                cd2, target_info["cd2_entry_path"], kind, season, cfg, strict=True
                            )
                            cloud_keys = set(baseline)
                        if not self._missing_for_resolution(virt, cand, cloud_keys):
                            continue
                        resolve_left -= 1
                        try:
                            if paid:
                                paid_attempted = True
                                cand = await re0.unlock(cand, "auto_unlock_with_budget")
                            else:
                                cand = await re0.resolve(cand)
                        except Exception as exc:
                            stats["re0_err"] = stats.get("re0_err", 0) + 1
                            self.log.warning("MC 桥接 #%s RE0 取链失败: %s", detail.get("id"), diag_message(exc))
                            resolve_left = 0
                            continue
                        if not cand.url:
                            continue

                    code, _ = parse_115_share_code(cand.url)
                    if not code or code in resolved_codes:
                        continue
                    if code in dead_shares:
                        dead_skipped += 1
                        stats["dead_share_skipped"] = stats.get("dead_share_skipped", 0) + 1
                        continue
                    resolved_codes.add(code)
                    try:
                        res = await self._transfer_share_link(
                            cd2,
                            http,
                            virt,
                            cand.url,
                            cand.password,
                            target_info,
                            cfg,
                            use_snap_precheck=False,
                            verify_snap_content=True,
                            source=cand.source,
                            stats=stats,
                            remaining_quota=quota_left,
                        )
                    except Exception as exc:
                        if _is_permanent_dead_share_error(exc):
                            await self._mark_dead_share(code, diag_message(exc))
                            dead_shares[code] = {"ts": int(time.time()), "reason": "dead_share"}
                            stats["dead_share_marked"] = stats.get("dead_share_marked", 0) + 1
                            continue
                        # Transient CD2/network/session error: NEVER blacklist share; stop this pass cleanly.
                        err_txt = safe_error(exc)
                        self.log.warning("MC 桥接 #%s 临时转存异常（不拉黑分享）: %s", detail.get("id"), err_txt)
                        if "/115open" in err_txt.lower() and "cookie" in err_txt.lower():
                            stats["need_cookie_115"] = stats.get("need_cookie_115", 0) + 1
                        else:
                            stats["transfer_transient_err"] = stats.get("transfer_transient_err", 0) + 1
                        break
                    got = res.get("landed") or []
                    if not got:
                        reason_code = str(res.get("reason") or "")
                        if reason_code in ("share_invalid", "share_expired", "share_not_found"):
                            await self._mark_dead_share(code, reason_code)
                            dead_shares[code] = {"ts": int(time.time()), "reason": reason_code}
                            stats["dead_share_marked"] = stats.get("dead_share_marked", 0) + 1
                        continue
                    total_landed.extend(got)
                    total_landed_bytes += int(res.get("landed_bytes") or 0)
                    max_landed_res_rank = max(max_landed_res_rank, _detect_resolution_rank(cand.title))
                    if isinstance(res.get("scan_target"), dict):
                        last_scan_target = res["scan_target"]
                    if kind == "tv" and mc_id_int > 0:
                        await self._remember_mc_saved_share(
                            mc_id_int,
                            code=code,
                            url=cand.url,
                            password=cand.password,
                            source=cand.source,
                            season=season,
                            share_progress=(virt.get("share_progress") or {}).get(code),
                            bump_front=True,
                        )
                    quota_left = max(0, quota_left - len(got))
                    if kind == "movie" and got:
                        break
                    if kind != "movie" and expected_codes and expected_codes <= set(virt.get("landed_episodes") or []):
                        break
        finally:
            if cd2 is not None:
                close_fn = getattr(cd2, "close", None)
                if callable(close_fn):
                    await close_fn()
            if own_http:
                await http.aclose()

        target_total = sum(1 if kind == "movie" else len(eps) for _, eps in season_plan)
        remaining = max(0, target_total - len(total_landed))
        q_filtered = sum(stats.get(k, 0) for k in ("quality_cam", "quality_res", "quality_sub"))
        if not dry_run and dead_skipped > 0:
            await self._bump_mc_metrics(dead_shares_skipped=dead_skipped)
        return {
            "landed": total_landed,
            "landed_bytes": total_landed_bytes,
            "max_res_rank": max_landed_res_rank,
            "scan_target": last_scan_target,
            "candidates": total_candidates,
            "matched": total_matched,
            "quality_filtered": q_filtered,
            "dead_skipped": dead_skipped,
            "remaining_missing": remaining,
            "provider_counts": provider_counts,
            "provider_errors": provider_errors,
            "stats": stats,
        }

    async def evaluate_mc_subscription(
        self,
        mc_sub_id: int,
        *,
        reason: str = "poll",
        force_cloud: bool = False,
        bypass_scope: bool = False,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """Evaluate one MovieClaw subscription for cloud-first / PT-fallback / timed cloud reclaim."""
        cfg = await self.get_settings()
        if not dry_run and (not cfg.cd2_endpoint or not cfg.cd2_token):
            raise PublicError(400, "请先配置 CloudDrive2 地址与 API Token")

        async with self._mc_lock(mc_sub_id):
            detail = await self._fetch_mc_detail(mc_sub_id)
            if not detail or not detail.get("id"):
                raise PublicError(404, "未找到对应的 MovieClaw 订阅")

            media = detail.get("media") or {}
            kind = str(media.get("kind") or "tv").lower()
            mc_status = str(detail.get("status") or "active").lower()
            records = await self._load_mc_bridge_records()
            prev = dict(records.get(str(mc_sub_id)) or {})
            now = time.time()
            was_paused_by_plugin = bool(prev.get("paused_by_plugin"))

            if mc_status == "completed":
                if not dry_run:
                    await self._update_mc_record(mc_sub_id, {
                        "state": "completed",
                        "paused_by_plugin": False,
                        "last_checked_at": int(now),
                        "last_reason": "MovieClaw 已收齐入库",
                    })
                return {"mc_sub_id": mc_sub_id, "smart_class": "completed", "decision": "completed", "reason": "MovieClaw 已收齐入库"}

            if mc_status == "paused" and not was_paused_by_plugin:
                return {"mc_sub_id": mc_sub_id, "smart_class": "paused_user", "decision": "skip", "reason": "MC 订阅处于用户手动暂停状态，跳过"}

            in_scope, scope_reason = self.is_mc_sub_in_scope(detail, cfg)
            if not in_scope and not bypass_scope:
                if not dry_run and was_paused_by_plugin:
                    restored = await self._set_mc_tracking_state(mc_sub_id, "active")
                    await self._update_mc_record(mc_sub_id, {"paused_by_plugin": not restored, "state": "exempt"})
                return {"mc_sub_id": mc_sub_id, "smart_class": "exempt", "decision": "skip", "reason": scope_reason}

            parsed = _parse_mc_wanted(detail, kind)
            if parsed["missing_count"] == 0 and parsed["in_flight"] == 0:
                if not dry_run:
                    restored = True
                    if was_paused_by_plugin:
                        restored = await self._set_mc_tracking_state(mc_sub_id, "active")
                    await self._update_mc_record(mc_sub_id, {
                        "state": "completed",
                        "paused_by_plugin": not restored,
                        "last_checked_at": int(now),
                        "last_reason": "当前无已播缺失集",
                    })
                return {"mc_sub_id": mc_sub_id, "smart_class": "completed", "decision": "completed", "reason": "当前无已播缺失集"}

            movie_unreleased = False
            unreleased_reason = ""
            if kind == "movie" and parsed["missing_count"] > 0:
                title_details = None
                tmdb_id = media.get("tmdb_id")
                if tmdb_id and not media.get("release_date"):
                    try:
                        title_details = await self._fetch_title_details_cached(f"tmdb:movie:{int(tmdb_id)}")
                    except Exception:
                        title_details = None
                movie_unreleased, unreleased_reason = _is_unreleased_movie(detail, title_details)
                if movie_unreleased and not force_cloud:
                    note = f"该电影尚未上映（{unreleased_reason}），自动跳过不占分流名额，待上映后再查"
                    if not dry_run:
                        restored = True
                        if was_paused_by_plugin:
                            restored = await self._set_mc_tracking_state(mc_sub_id, "active")
                        await self._update_mc_record(mc_sub_id, {
                            "state": "unreleased",
                            "paused_by_plugin": not restored,
                            "last_checked_at": int(now),
                            "last_reason": note,
                        })
                    return {
                        "mc_sub_id": mc_sub_id,
                        "smart_class": "unreleased",
                        "decision": "unreleased",
                        "reason": note,
                    }

            active_dls = await self._fetch_mc_active_downloads(mc_sub_id)
            healthy_dl = _has_healthy_active_download(active_dls)
            stuck_reclaim = reason == "download_stuck" and not healthy_dl
            if healthy_dl or (parsed["in_flight"] > 0 and not stuck_reclaim):
                if not dry_run:
                    restored = True
                    if was_paused_by_plugin:
                        restored = await self._set_mc_tracking_state(mc_sub_id, "active")
                    note = "暂无法读取下载器状态，为防冲突先让路给 PT" if active_dls is None else "检测到 PT 正在下载中，网盘自动让路不冲突"
                    await self._update_mc_record(mc_sub_id, {
                        "state": "pt_downloading",
                        "paused_by_plugin": not restored,
                        "last_checked_at": int(now),
                        "last_reason": note,
                    })
                return {
                    "mc_sub_id": mc_sub_id,
                    "smart_class": "pt_downloading",
                    "decision": "yield_to_pt",
                    "reason": "暂无法读取下载器状态，为防冲突先让路给 PT" if active_dls is None else "检测到 PT 正在下载中，网盘自动让路不冲突",
                }

            reclaim_sec = _reclaim_cooldown_seconds(cfg, int(prev.get("consecutive_misses") or 1))
            prev_state = str(prev.get("state") or "")
            pt_since = float(prev.get("pt_fallback_since") or 0)
            is_reclaim_attempt = prev_state in ("pt_fallback", "pt_downloading") or stuck_reclaim
            if (
                prev_state == "pt_fallback"
                and not force_cloud
                and not stuck_reclaim
                and pt_since > 0
                and (now - pt_since) < reclaim_sec
            ):
                left_min = max(1, int((pt_since + reclaim_sec - now + 59) // 60))
                return {
                    "mc_sub_id": mc_sub_id,
                    "smart_class": "pt_fallback",
                    "decision": "wait_pt",
                    "reason": f"已交给 PT 兜底（约 {left_min} 分钟后若还没下到会自动再查网盘）",
                    "reclaim_left_minutes": left_min,
                }

            # Perform cloud-first (or timed/stuck cloud-reclaim) check.
            # Guarantee MC tracking state is ALWAYS restored in finally even on CancelledError or 413.
            need_restore_active = (not dry_run) and was_paused_by_plugin
            still_paused = was_paused_by_plugin
            cloud_res: Optional[Dict[str, Any]] = None
            try:
                if not dry_run and cfg.mc_bridge_auto_pause_pt and mc_status == "active":
                    if await self._set_mc_tracking_state(mc_sub_id, "paused"):
                        need_restore_active = True
                        still_paused = True
                        await self._update_mc_record(mc_sub_id, {
                            "state": "cloud_checking",
                            "paused_by_plugin": True,
                            "last_checked_at": int(now),
                            "last_reason": "正在优先检索 115 网盘片源",
                        })

                cloud_res = await self._try_cloud_for_mc(
                    detail,
                    parsed,
                    cfg,
                    dry_run=dry_run,
                    include_in_flight=stuck_reclaim,
                    is_reclaim_attempt=is_reclaim_attempt,
                )
            except BaseException as exc:
                if need_restore_active:
                    restored = False
                    try:
                        restored = bool(await asyncio.shield(self._set_mc_tracking_state(mc_sub_id, "active")))
                    except Exception:
                        restored = False
                    if isinstance(exc, Exception):
                        try:
                            await self._update_mc_record(mc_sub_id, {
                                "state": "pt_fallback",
                                "paused_by_plugin": not restored,
                                "pt_fallback_since": int(pt_since or now),
                                "last_checked_at": int(now),
                                "last_reason": f"网盘检索异常已恢复PT：{diag_message(exc)}" if restored else f"网盘检索异常且恢复追踪失败：{diag_message(exc)}",
                            })
                        except Exception:
                            pass
                raise
            finally:
                if not dry_run and need_restore_active and cloud_res is not None:
                    restored = bool(await asyncio.shield(self._set_mc_tracking_state(mc_sub_id, "active")))
                    still_paused = not restored

            landed = (cloud_res or {}).get("landed") or []
            matched = int((cloud_res or {}).get("matched") or 0)
            q_filtered = int((cloud_res or {}).get("quality_filtered") or 0)
            miss_detail = _format_cloud_miss_detail(cloud_res, cfg)
            check_detail = {
                "candidates": int((cloud_res or {}).get("candidates") or 0),
                "matched": matched,
                "quality_filtered": q_filtered,
                "provider_counts": (cloud_res or {}).get("provider_counts") or {},
                "provider_errors": (cloud_res or {}).get("provider_errors") or {},
                "stats": (cloud_res or {}).get("stats") or {},
                "summary": miss_detail,
            }
            if dry_run:
                decision = "cloud_reclaim_ready" if (matched > 0 and is_reclaim_attempt) else ("cloud_ready" if matched > 0 else "pt_fallback")
                qf_note = f"（已过滤不达标 {q_filtered} 条）" if q_filtered else ""
                return {
                    "mc_sub_id": mc_sub_id,
                    "dry_run": True,
                    "decision": decision,
                    "missing_count": parsed["missing_count"],
                    "cloud_candidates": (cloud_res or {}).get("candidates", 0),
                    "cloud_matched": matched,
                    "quality_filtered": q_filtered,
                    "check_detail": check_detail,
                    "reason": (f"预演命中 {matched} 条达标免费 115 资源，可优先走网盘秒存{qf_note}"
                               if matched > 0 else f"预演未找到可用免费 115 资源（{miss_detail}），将交由 PT 下载"),
                }

            if landed:
                self._notify_strm_archived('mc_bridge')
                new_state = "cloud_reclaimed" if is_reclaim_attempt else "cloud_landed"
                landed_bytes = int((cloud_res or {}).get("landed_bytes") or 0)
                scan_target = (cloud_res or {}).get("scan_target")
                prior_landed = int(((cloud_res or {}).get("stats") or {}).get("prior_link_landed") or 0)
                via_prior_only = prior_landed >= len(landed) and int((cloud_res or {}).get("candidates") or 0) == 0
                if via_prior_only:
                    note = (
                        f"PT 超时未下到，已从上次成功 115 旧链秒存新增 {len(landed)} 个文件并通知扫库"
                        if is_reclaim_attempt
                        else f"已从上次成功 115 旧链秒存新增 {len(landed)} 个文件并通知扫库"
                    )
                else:
                    note = (
                        f"PT 超时未下到，已切回网盘秒存 {len(landed)} 个文件并通知扫库"
                        if is_reclaim_attempt
                        else f"已优先通过网盘秒存 {len(landed)} 个文件并通知扫库"
                    )
                new_res_rank = max(int(prev.get("best_res_rank") or 0), int((cloud_res or {}).get("max_res_rank") or 0))
                target_rank = _RES_RANK.get(str(cfg.mc_bridge_upgrade_target or "2160p").lower(), 3)
                patch_rec: Dict[str, Any] = {
                    "state": new_state,
                    "pipeline_stage": "115_saved",
                    "last_landed_at": int(now),
                    "imported_before_land": int(parsed.get("imported") or 0),
                    "rescan_attempts": 0,
                    "best_res_rank": new_res_rank,
                    "upgrade_done": bool(new_res_rank >= target_rank),
                    "paused_by_plugin": still_paused,
                    "pt_fallback_since": 0,
                    "last_checked_at": int(now),
                    "last_reason": note,
                    "cloud_landed_count": int(prev.get("cloud_landed_count") or 0) + len(landed),
                    "cloud_reclaim_count": int(prev.get("cloud_reclaim_count") or 0) + (1 if is_reclaim_attempt else 0),
                    "consecutive_misses": 0,
                }
                if isinstance(scan_target, dict) and scan_target.get("library_id") and scan_target.get("mc_entry_path"):
                    patch_rec["scan_target"] = scan_target
                await self._update_mc_record(mc_sub_id, patch_rec)
                await self._bump_mc_metrics(saved_files=len(landed), saved_bytes=landed_bytes)
                await self.activity.record(
                    "mc_bridge_reclaimed" if is_reclaim_attempt else "mc_bridge_landed",
                    level="info",
                    sub_id=f"mc_{mc_sub_id}",
                    landed=len(landed),
                    upgraded=0,
                )
                if cfg.mc_bridge_notify and callable(self.emit_event):
                    try:
                        gb_txt = f"（约省 {landed_bytes / (1024 ** 3):.2f} GB 本地流量）" if landed_bytes > 0 else ""
                        action_txt = "PT 超时未下到，已自动切回 115 网盘秒存" if is_reclaim_attempt else "已优先通过 115 网盘秒存"
                        await self.emit_event(
                            "yunpan-sub.landed",
                            {
                                "title": f"MC 智能分流 · 订阅 #{mc_sub_id}",
                                "message": f"{action_txt} {len(landed)} 个文件{gb_txt}，已触发定向扫库。",
                            },
                        )
                    except Exception as exc:
                        self.log.warning("MC 智能分流战报通知发送失败: %s", safe_error(exc))
                return {
                    "mc_sub_id": mc_sub_id,
                    "smart_class": new_state,
                    "pipeline_stage": "115_saved",
                    "decision": new_state,
                    "landed": len(landed),
                    "landed_bytes": landed_bytes,
                    "reason": note,
                }

            if movie_unreleased:
                note = f"该电影尚未上映（{unreleased_reason}），{miss_detail}；已交回 MovieClaw 等待上映档期，不强行搜 PT"
                await self._update_mc_record(mc_sub_id, {
                    "state": "unreleased",
                    "paused_by_plugin": still_paused,
                    "pt_fallback_since": 0,
                    "last_checked_at": int(now),
                    "last_reason": note,
                })
                return {
                    "mc_sub_id": mc_sub_id,
                    "smart_class": "unreleased",
                    "decision": "unreleased",
                    "pt_kicked": False,
                    "check_detail": check_detail,
                    "reason": note,
                }

            kicked = False
            if not is_reclaim_attempt and not still_paused:
                kicked = await self._kick_mc_pt_search(mc_sub_id)
            misses = int(prev.get("consecutive_misses") or 0) + 1
            next_wait_min = max(1, _reclaim_cooldown_seconds(cfg, misses) // 60)
            note = (
                f"网盘复查暂无可用免费源（{miss_detail}），继续交由 PT 兜底，约 {next_wait_min} 分钟后再查"
                if is_reclaim_attempt
                else f"网盘暂无可用免费源（{miss_detail}），已交由 PT 搜索下载，{next_wait_min} 分钟内未下到将再查网盘"
            )
            await self._update_mc_record(mc_sub_id, {
                "state": "pt_fallback",
                "paused_by_plugin": still_paused,
                "pt_fallback_since": int(now),
                "last_checked_at": int(now),
                "last_reason": note,
                "consecutive_misses": misses,
            })
            await self.activity.record(
                "mc_bridge_pt_fallback",
                level="info",
                sub_id=f"mc_{mc_sub_id}",
                skipped=1,
            )
            return {
                "mc_sub_id": mc_sub_id,
                "smart_class": "pt_fallback",
                "decision": "pt_fallback",
                "pt_kicked": kicked,
                "check_detail": check_detail,
                "reason": note,
            }

    async def evaluate_mc_upgrade(
        self,
        mc_sub_id: int,
        *,
        dry_run: bool = False,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Watch-first, upgrade-later in 115 cloud: replace lower-res cloud files atomically with free higher-res 115 sources."""
        cfg = await self.get_settings()
        if not dry_run and (not cfg.cd2_endpoint or not cfg.cd2_token):
            raise PublicError(400, "请先配置 CloudDrive2 地址与 API Token")

        mc_id = int(mc_sub_id)
        async with self._mc_lock(mc_id):
            detail = await self._fetch_mc_detail(mc_id)
            if not detail or not detail.get("id"):
                raise PublicError(404, "未找到对应的 MovieClaw 订阅")
            records = await self._load_mc_bridge_records()
            prev = dict(records.get(str(mc_id)) or {})
            now = time.time()
            mc_status = str(detail.get("status") or "active").lower()

            if not force and not cfg.mc_bridge_upgrade_enabled:
                return {"mc_sub_id": mc_id, "decision": "skip", "reason": "未开启网盘先看后洗"}

            if not force and mc_status == "paused" and not prev.get("paused_by_plugin"):
                return {"mc_sub_id": mc_id, "decision": "skip", "reason": "MC 订阅处于用户手动暂停状态，跳过洗版"}

            in_scope, scope_reason = self.is_mc_sub_in_scope(detail, cfg)
            if not in_scope and not force:
                return {"mc_sub_id": mc_id, "decision": "skip", "reason": scope_reason}

            target_rank = _RES_RANK.get(str(cfg.mc_bridge_upgrade_target or "2160p").lower(), 3)
            cur_rank = int(prev.get("best_res_rank") or 0)
            if not force and (prev.get("upgrade_done") or cur_rank >= target_rank):
                return {"mc_sub_id": mc_id, "decision": "already_target", "reason": "当前清晰度已达目标，无需洗版"}

            last_up = float(prev.get("last_upgrade_check_at") or 0)
            if not force and last_up > 0 and (now - last_up) < _UPGRADE_CHECK_INTERVAL_SECONDS:
                return {"mc_sub_id": mc_id, "decision": "cooldown", "reason": "距上次洗版检测不足 6 小时"}

            active_dls = await self._fetch_mc_active_downloads(mc_id)
            if _has_healthy_active_download(active_dls):
                return {"mc_sub_id": mc_id, "decision": "yield_to_pt", "reason": "检测到下载器正在运行，暂缓洗版"}

            media = detail.get("media") or {}
            kind = str(media.get("kind") or "tv").lower()
            tmdb_id = media.get("tmdb_id")
            is_anime = False
            td_up: Optional[Dict[str, Any]] = None
            if tmdb_id:
                try:
                    td_up = await self._fetch_title_details_cached(f"tmdb:{kind}:{int(tmdb_id)}")
                    is_anime = _is_anime_from_genres(td_up.get("genres"), td_up.get("genre_ids"))
                except Exception:
                    td_up = None
                    is_anime = False

            # Build per-season upgrade plan scoped to already-imported episodes (never mix in missing/unaired eps).
            if kind == "movie":
                upgrade_plan: List[Tuple[int, List[int]]] = [(1, [])]
            else:
                imp_by_season: Dict[int, List[int]] = {}
                for w in detail.get("wanted") or []:
                    if isinstance(w, dict) and str(w.get("status") or "").lower() == "imported":
                        sn = int(w.get("season_number") or 1)
                        ep = int(w.get("episode_number") or 0)
                        if ep > 0:
                            imp_by_season.setdefault(sn, []).append(ep)
                if imp_by_season:
                    upgrade_plan = [(sn, sorted(set(eps))) for sn, eps in sorted(imp_by_season.items())]
                else:
                    sel_seasons = sorted({int(s) for s in (detail.get("selected_seasons") or [1]) if int(s) >= 1})
                    upgrade_plan = [(sn, []) for sn in (sel_seasons or [1])]

            dead_shares = await self._load_dead_shares()
            cd2 = None
            http = None
            own_http = False
            upgraded_files: List[str] = []
            upgraded_bytes = 0
            best_found_rank = cur_rank
            matched_higher = 0
            seasons_reached_target = 0
            stats: Dict[str, int] = {}
            try:
                if not dry_run:
                    cd2 = self._make_cd2(cfg)
                http, own_http = await self._http()
                quota_left = int(cfg.max_transfer_per_sync or 10)
                pref_res = "4K" if cfg.mc_bridge_upgrade_target == "2160p" else "1080P"

                for season_num, target_eps in upgrade_plan:
                    if quota_left <= 0:
                        break
                    virt = self._build_virtual_sub(detail, season_num, target_eps, is_anime)
                    virt["best_version"] = True
                    target_info = await self.resolve_target_paths(virt, cfg, allow_missing_root=dry_run)
                    is_chinese_up = _is_chinese_media(detail, td_up, str(target_info.get("library_name") or ""))
                    raw_candidates = await self._discover_candidates(http, virt, cfg, readonly=dry_run)
                    scored: List[Tuple[int, int, int, Any]] = []
                    for cand in raw_candidates:
                        if cand.link_type != "115":
                            continue
                        if getattr(cand, "fee", "free") not in ("free", "unlocked"):
                            continue  # Strictly free-only cloud upgrades, never spend points
                        if cand.source in ("re0", "nullbr") and not cand.title.strip():
                            continue
                        c_rank = _detect_resolution_rank(cand.title)
                        if c_rank <= cur_rank or c_rank < min(2, target_rank):
                            continue
                        ok_match, _, bonus = self._match(virt, cand.title, source=cand.source)
                        if not ok_match:
                            continue
                        gate_ok, _ = _passes_bridge_quality_gate(
                            cand.title, cfg, is_chinese_media=is_chinese_up
                        )
                        if not gate_ok:
                            continue
                        q_ok, q_score, _ = score_media_quality(
                            cand.title, strict=not cand.url, prefer_resolution=pref_res,
                            prefer_source=cfg.prefer_source, prefer_chinese_sub=cfg.prefer_chinese_sub,
                        )
                        if not q_ok:
                            continue
                        scored.append((-c_rank, _provider_priority_rank(cand, cfg), -(bonus + q_score), cand))

                    scored.sort(key=lambda x: (x[0], x[1], x[2]))
                    matched_higher += len(scored)
                    if dry_run or not scored:
                        continue

                    re0 = Re0(self, http, cfg)
                    resolve_left = RE0_MAX_RESOLVES_PER_CHECK
                    resolved_codes = set()
                    season_upgraded_eps: set = set()
                    season_best_rank = cur_rank
                    for neg_rank, _, _, cand in scored:
                        if quota_left <= 0:
                            break
                        if not cand.url:
                            if cand.source != "re0" or not getattr(cand, "slug", "") or resolve_left <= 0:
                                continue
                            resolve_left -= 1
                            try:
                                cand = await re0.resolve(cand)
                            except Exception:
                                resolve_left = 0
                                continue
                            if not cand.url:
                                continue
                        code, _ = parse_115_share_code(cand.url)
                        if not code or code in resolved_codes or code in dead_shares:
                            continue
                        resolved_codes.add(code)
                        try:
                            res = await self._transfer_share_link(
                                cd2, http, virt, cand.url, cand.password, target_info, cfg,
                                use_snap_precheck=False, verify_snap_content=True,
                                source=cand.source, stats=stats, remaining_quota=quota_left,
                            )
                        except Exception as exc:
                            if _is_permanent_dead_share_error(exc):
                                await self._mark_dead_share(code, diag_message(exc))
                                continue
                            break
                        got = res.get("landed") or []
                        if got:
                            upgraded_files.extend(got)
                            upgraded_bytes += int(res.get("landed_bytes") or 0)
                            season_best_rank = max(season_best_rank, -neg_rank)
                            best_found_rank = max(best_found_rank, -neg_rank)
                            season_upgraded_eps.update(virt.get("landed_episodes") or [])
                            quota_left = max(0, quota_left - len(got))
                            if kind == "movie":
                                break
                            expected_codes = {f"S{season_num:02d}E{ep:02d}" for ep in target_eps}
                            if expected_codes and expected_codes <= season_upgraded_eps:
                                break
                    if season_best_rank >= target_rank:
                        if kind == "movie":
                            seasons_reached_target += 1
                        else:
                            expected_codes = {f"S{season_num:02d}E{ep:02d}" for ep in target_eps}
                            if expected_codes and expected_codes <= season_upgraded_eps:
                                seasons_reached_target += 1
            finally:
                try:
                    if cd2 is not None:
                        close_fn = getattr(cd2, "close", None)
                        if callable(close_fn):
                            await close_fn()
                finally:
                    if own_http and http is not None:
                        await http.aclose()

            if dry_run:
                return {
                    "mc_sub_id": mc_id,
                    "dry_run": True,
                    "decision": "upgrade_ready" if matched_higher > 0 else "no_higher_source",
                    "matched_higher": matched_higher,
                    "reason": f"预演发现 {matched_higher} 条更高清晰度免费 115 源，可云端洗版" if matched_higher > 0 else "暂未发现更高清晰度的免费 115 洗版源",
                }

            done = bool(upgrade_plan) and seasons_reached_target >= len(upgrade_plan) and best_found_rank >= target_rank
            if upgraded_files:
                self._notify_strm_archived('mc_bridge_upgrade')
                note = f"网盘洗高码替换 {len(upgraded_files)} 个文件（已达目标停洗）" if done else f"网盘洗高码替换 {len(upgraded_files)} 个文件"
                await self._update_mc_record(mc_id, {
                    "best_res_rank": best_found_rank,
                    "upgrade_done": done,
                    "last_upgrade_check_at": int(now),
                    "cloud_upgrade_count": int(prev.get("cloud_upgrade_count") or 0) + len(upgraded_files),
                    "pipeline_stage": "115_saved",
                    "last_landed_at": int(now),
                    "last_reason": note,
                })
                await self._bump_mc_metrics(saved_files=len(upgraded_files), saved_bytes=upgraded_bytes, cloud_upgrades=len(upgraded_files))
                await self.activity.record("mc_bridge_upgraded", level="info", sub_id=f"mc_{mc_id}", upgraded=len(upgraded_files))
                if cfg.mc_bridge_notify and callable(self.emit_event):
                    try:
                        await self.emit_event("yunpan-sub.landed", {
                            "title": f"MC 网盘洗高码 · 订阅 #{mc_id}",
                            "message": f"已在 115 云端原子替换 {len(upgraded_files)} 个高码文件并触发定向扫库。",
                        })
                    except Exception:
                        pass
                return {"mc_sub_id": mc_id, "decision": "upgraded", "upgraded": len(upgraded_files), "upgrade_done": done, "reason": note}

            await self._update_mc_record(mc_id, {"last_upgrade_check_at": int(now)})
            return {"mc_sub_id": mc_id, "decision": "no_higher_source", "reason": "暂未发现更高清晰度的免费 115 洗版源"}

    async def mc_bridge_action(self, mc_sub_id: int, action: str) -> Dict[str, Any]:
        mc_id = int(mc_sub_id)
        if action == "dry_run":
            return await self.evaluate_mc_subscription(mc_id, reason="manual_dry_run", force_cloud=True, bypass_scope=True, dry_run=True)
        if action == "check_cloud":
            return await self.evaluate_mc_subscription(mc_id, reason="manual_cloud", force_cloud=True, bypass_scope=True, dry_run=False)
        if action == "check_upgrade":
            return await self.evaluate_mc_upgrade(mc_id, dry_run=False, force=True)
        if action == "fallback_pt":
            async with self._mc_lock(mc_id):
                restored = await self._set_mc_tracking_state(mc_id, "active")
                kicked = await self._kick_mc_pt_search(mc_id) if restored else False
                now = int(time.time())
                await self._update_mc_record(mc_id, {
                    "state": "pt_fallback",
                    "paused_by_plugin": not restored,
                    "pt_fallback_since": now,
                    "last_checked_at": now,
                    "last_reason": "已手动交给 PT 搜索下载" if restored else "恢复 MovieClaw 追踪失败，请点击「安全恢复暂缓」重试",
                })
                return {
                    "mc_sub_id": mc_id,
                    "smart_class": "pt_fallback",
                    "pt_kicked": kicked,
                    "ok": restored,
                    "reason": "已手动交给 PT 搜索下载" if restored else "恢复 MovieClaw 追踪失败，请稍后重试",
                }
        if action == "exclude":
            async with self._mc_lock(mc_id):
                await self._mutate_bridge_scope_lists(add_excluded=mc_id)
                records = await self._load_mc_bridge_records()
                was_paused = bool((records.get(str(mc_id)) or {}).get("paused_by_plugin"))
                restored = (await self._set_mc_tracking_state(mc_id, "active")) if was_paused else True
                await self._update_mc_record(mc_id, {
                    "state": "exempt",
                    "paused_by_plugin": not restored,
                    "last_reason": "已设为不走网盘分流，改由 MovieClaw 原样走 PT",
                })
                return {
                    "mc_sub_id": mc_id,
                    "smart_class": "exempt",
                    "ok": restored,
                    "reason": "已设为不走网盘分流，改由 MovieClaw 原样走 PT",
                }
        if action == "include":
            async with self._mc_lock(mc_id):
                await self._mutate_bridge_scope_lists(add_selected=mc_id)
                await self._update_mc_record(mc_id, {
                    "state": "pending",
                    "last_reason": "已加入网盘优先分流，等待下次检索",
                })
                return {
                    "mc_sub_id": mc_id,
                    "smart_class": "pending",
                    "ok": True,
                    "reason": "已加入网盘优先分流",
                }
        raise PublicError(400, "不支持的智能分流操作")

    async def _mutate_bridge_scope_lists(
        self, *, add_selected: Optional[int] = None, add_excluded: Optional[int] = None
    ) -> None:
        async with self.unlock_lock, self.auth_lock:
            cur = await self.get_settings()
            selected = list(cur.mc_bridge_selected_ids or [])
            excluded = list(cur.mc_bridge_excluded_ids or [])
            if add_excluded is not None:
                excluded = sorted(set(excluded) | {int(add_excluded)})
                selected = [x for x in selected if x != int(add_excluded)]
            if add_selected is not None:
                excluded = [x for x in excluded if x != int(add_selected)]
                selected = sorted(set(selected) | {int(add_selected)})
            cur.mc_bridge_selected_ids = selected
            cur.mc_bridge_excluded_ids = excluded
            await self.store.set("settings_v1", cur.model_dump(), secret=True)

    async def get_mc_subscription_detail(self, mc_sub_id: int) -> Dict[str, Any]:
        """Return episode-level gap breakdown, live download state, and smart-bridge history."""
        mc_id = int(mc_sub_id)
        cfg = await self.get_settings()
        detail = await self._fetch_mc_detail(mc_id)
        if not detail or not detail.get("id"):
            raise PublicError(404, "未找到对应的 MovieClaw 订阅")
        media = detail.get("media") or {}
        kind = str(media.get("kind") or "tv").lower()
        parsed = _parse_mc_wanted(detail, kind)
        active_dls = await self._fetch_mc_active_downloads(mc_id)
        records = await self._load_mc_bridge_records()
        rec = dict(records.get(str(mc_id)) or {})
        in_scope, scope_reason = self.is_mc_sub_in_scope(detail, cfg)
        reclaim_sec = _reclaim_cooldown_seconds(cfg, int(rec.get("consecutive_misses") or 1))
        pt_since = float(rec.get("pt_fallback_since") or 0)
        reclaim_left_min = 0
        if rec.get("state") == "pt_fallback" and pt_since > 0:
            reclaim_left_min = max(0, int((pt_since + reclaim_sec - time.time() + 59) // 60))
        return {
            "mc_sub_id": mc_id,
            "title": str(media.get("title") or ""),
            "year": media.get("year") or "",
            "kind": kind,
            "tmdb_id": media.get("tmdb_id"),
            "mc_status": str(detail.get("status") or "active").lower(),
            "in_scope": in_scope,
            "scope_reason": scope_reason,
            "smart_class": str(rec.get("state") or ("exempt" if not in_scope else "pending")),
            "smart_label": MC_CLASS_LABELS.get(str(rec.get("state") or ("exempt" if not in_scope else "pending")), "待检测"),
            "last_reason": str(rec.get("last_reason") or ""),
            "last_checked_at": int(rec.get("last_checked_at") or 0),
            "reclaim_left_minutes": reclaim_left_min,
            "cloud_landed_count": int(rec.get("cloud_landed_count") or 0),
            "cloud_reclaim_count": int(rec.get("cloud_reclaim_count") or 0),
            "consecutive_misses": int(rec.get("consecutive_misses") or 0),
            "paused_by_plugin": bool(rec.get("paused_by_plugin")),
            "wanted_summary": {
                "total": parsed["total"],
                "imported": parsed["imported"],
                "in_flight": parsed["in_flight"],
                "missing_count": parsed["missing_count"],
                "missing_by_season": {str(k): v for k, v in parsed["missing_by_season"].items()},
                "in_flight_by_season": {str(k): v for k, v in parsed["in_flight_by_season"].items()},
            },
            "active_downloads_ok": active_dls is not None,
            "active_downloads_count": len(active_dls) if isinstance(active_dls, list) else -1,
            "healthy_active_download": _has_healthy_active_download(active_dls),
        }

    async def recover_all_paused_mc_subs(self) -> Dict[str, Any]:
        """Safely restore any MovieClaw subscriptions previously paused by this plugin (and prune deleted orphans)."""
        records = await self._load_mc_bridge_records()
        paused_ids = [int(rec.get("mc_sub_id") or int(k)) for k, rec in records.items() if rec.get("paused_by_plugin")]
        live_ids: Optional[set] = None
        if paused_ids:
            try:
                live_ids = {int(ms.get("id") or 0) for ms in await self._fetch_mc_subscriptions() if ms.get("id")}
            except Exception:
                live_ids = None
        recovered: List[int] = []
        pruned: List[int] = []
        failed: List[int] = []
        for mc_id in paused_ids:
            async with self._mc_lock(mc_id):
                if live_ids is not None and mc_id not in live_ids:
                    await self._delete_mc_record(mc_id)
                    pruned.append(mc_id)
                    continue
                ok = await self._set_mc_tracking_state(mc_id, "active")
                if ok:
                    recovered.append(mc_id)
                    await self._update_mc_record(mc_id, {
                        "paused_by_plugin": False,
                        "state": "pending",
                        "last_reason": "已由安全守护恢复 MC 原生追踪",
                    })
                else:
                    # Confirm whether it was deleted in MC before marking failed.
                    try:
                        det = await self._fetch_mc_detail(mc_id)
                    except Exception:
                        det = {}
                    if not det or not det.get("id"):
                        await self._delete_mc_record(mc_id)
                        pruned.append(mc_id)
                    else:
                        failed.append(mc_id)
        return {"found": len(paused_ids), "recovered": recovered, "pruned": pruned, "failed": failed}

    async def mc_bridge_batch_action(self, action: str, ids: List[int]) -> Dict[str, Any]:
        """Run batch include/exclude/dry_run/check_cloud/fallback_pt across selected MC subscriptions."""
        unique_ids = list(dict.fromkeys(int(i) for i in ids if int(i) > 0))[:50]
        if not unique_ids:
            raise PublicError(400, "请至少选择一条 MovieClaw 订阅")

        if action in ("include", "exclude"):
            async with self.unlock_lock, self.auth_lock:
                cur = await self.get_settings()
                selected = set(cur.mc_bridge_selected_ids or [])
                excluded = set(cur.mc_bridge_excluded_ids or [])
                if action == "include":
                    selected.update(unique_ids)
                    excluded.difference_update(unique_ids)
                else:
                    excluded.update(unique_ids)
                    selected.difference_update(unique_ids)
                cur.mc_bridge_selected_ids = sorted(selected)
                cur.mc_bridge_excluded_ids = sorted(excluded)
                await self.store.set("settings_v1", cur.model_dump(), secret=True)
            results = []
            for mc_id in unique_ids:
                async with self._mc_lock(mc_id):
                    if action == "exclude":
                        recs = await self._load_mc_bridge_records()
                        was_paused = bool((recs.get(str(mc_id)) or {}).get("paused_by_plugin"))
                        restored = (await self._set_mc_tracking_state(mc_id, "active")) if was_paused else True
                        await self._update_mc_record(mc_id, {
                            "state": "exempt",
                            "paused_by_plugin": not restored,
                            "last_reason": "已批量豁免，交由 MC 原生管理",
                        })
                        results.append({"mc_sub_id": mc_id, "ok": restored, "smart_class": "exempt"})
                    else:
                        await self._update_mc_record(mc_id, {
                            "state": "pending",
                            "last_reason": "已批量纳入智能分流接管范围",
                        })
                        results.append({"mc_sub_id": mc_id, "ok": True, "smart_class": "pending"})
            return {"action": action, "total": len(unique_ids), "ok_count": len(results), "results": results}

        cfg = await self.get_settings()
        results = []
        ok_count = 0
        for idx, mc_id in enumerate(unique_ids):
            try:
                res = await self.mc_bridge_action(mc_id, action)
                results.append(dict(res, ok=True))
                ok_count += 1
            except Exception as exc:
                results.append({"mc_sub_id": mc_id, "ok": False, "error": safe_error(exc)})
            if action != "dry_run" and idx + 1 < len(unique_ids) and cfg.pace_seconds > 0:
                await asyncio.sleep(min(cfg.pace_seconds, 1.5))
        return {"action": action, "total": len(unique_ids), "ok_count": ok_count, "results": results}

    async def poll_mc_bridge(self, *, dry_run: bool = False, limit: Optional[int] = None) -> Dict[str, Any]:
        """Batch-rotated evaluation of in-scope MovieClaw subscriptions + stranded pause self-heal."""
        cfg = await self.get_settings()
        if not cfg.mc_bridge_enabled and not dry_run:
            return {"enabled": False, "checked": 0, "landed": 0, "reclaimed": 0, "pt_fallback": 0, "results": []}
        caps = self._mc_ops_capabilities()
        if not all(caps.values()):
            return {"enabled": cfg.mc_bridge_enabled, "checked": 0, "error": "缺少 MC 订阅宿主权限", "results": []}

        mc_subs = await self._fetch_mc_subscriptions()
        records = await self._load_mc_bridge_records()
        now = time.time()
        max_n = max(1, min(50, int(limit or cfg.mc_bridge_batch_limit or 8)))

        # Prune orphan records whose MC subscription no longer exists (unless paused_by_plugin).
        pruned_orphans = 0
        if not dry_run and records:
            live_ids = {str(int(ms.get("id") or 0)) for ms in mc_subs if ms.get("id")}
            orphan_keys = [
                k for k, rec in records.items()
                if k not in live_ids and not rec.get("paused_by_plugin")
            ]
            if orphan_keys:
                async with self._store_lock:
                    fresh = await self._load_mc_bridge_records_unlocked()
                    for k in orphan_keys:
                        if k in fresh and not fresh[k].get("paused_by_plugin"):
                            fresh.pop(k, None)
                            pruned_orphans += 1
                    if pruned_orphans:
                        await self._save_mc_bridge_records_unlocked(fresh)
                        records = fresh
                    all_shares = await self._load_mc_saved_shares_unlocked()
                    share_orphans = [k for k in all_shares if k not in live_ids]
                    if share_orphans:
                        for k in share_orphans:
                            all_shares.pop(k, None)
                        await self._save_mc_saved_shares_unlocked(all_shares)

        # Self-heal any subscription previously paused by the plugin before an unexpected crash,
        # and advance 3-stage pipeline tracking (115_saved -> mc_imported or targeted auto-rescan).
        recovered_paused = 0
        auto_rescans = 0
        if not dry_run:
            for ms in mc_subs:
                mc_id = int(ms.get("id") or 0)
                st = str(ms.get("status") or "").lower()
                rec = records.get(str(mc_id)) or {}
                if st == "paused" and rec.get("paused_by_plugin"):
                    async with self._mc_lock(mc_id):
                        if await self._set_mc_tracking_state(mc_id, "active"):
                            ms["status"] = "active"
                            recovered_paused += 1
                            await self._update_mc_record(mc_id, {
                                "paused_by_plugin": False,
                                "state": "pending",
                                "last_reason": "检测到上次异常遗留暂停，已自动恢复追踪",
                            })
                if rec.get("pipeline_stage") == "115_saved":
                    prog = ms.get("progress") or {}
                    cur_imp = int(prog.get("imported") or 0)
                    prev_imp = int(rec.get("imported_before_land") or 0)
                    if st == "completed" or cur_imp > prev_imp:
                        await self._update_mc_record(mc_id, {
                            "pipeline_stage": "mc_imported",
                            "last_reason": "MC 已识别入库，爆米花可播",
                        })
                    else:
                        landed_at = float(rec.get("last_landed_at") or 0)
                        attempts = int(rec.get("rescan_attempts") or 0)
                        scan_target = rec.get("scan_target")
                        if (
                            landed_at > 0
                            and (now - landed_at) >= _AUTO_RESCAN_DELAY_SECONDS
                            and attempts < _MAX_AUTO_RESCANS
                            and isinstance(scan_target, dict)
                            and scan_target.get("library_id")
                            and scan_target.get("mc_entry_path")
                        ):
                            try:
                                scan_body = (
                                    {"cloud_paths": [scan_target["mc_entry_path"]]}
                                    if scan_target.get("is_cloud_folder", True)
                                    else {"paths": [scan_target["mc_entry_path"]]}
                                )
                                await self.ops.call("library.scan.start", {
                                    "library_id": scan_target["library_id"],
                                    "body": scan_body,
                                })
                                auto_rescans += 1
                                await self._update_mc_record(mc_id, {
                                    "rescan_attempts": attempts + 1,
                                    "last_landed_at": int(now),
                                    "last_reason": f"115 已秒存待识别，已自动补发第 {attempts + 1} 次定向扫库",
                                })
                            except Exception:
                                pass
            if auto_rescans:
                await self._bump_mc_metrics(auto_rescans=auto_rescans)

        candidates: List[Tuple[int, float, int]] = []
        cur_year = int(_today_iso_cn()[:4])
        for ms in mc_subs:
            mc_id = int(ms.get("id") or 0)
            st = str(ms.get("status") or "active").lower()
            if st != "active":
                continue
            in_scope, _ = self.is_mc_sub_in_scope(ms, cfg)
            if not in_scope:
                continue
            prog = ms.get("progress") or {}
            if int(prog.get("wanted") or 0) <= 0:
                continue
            rec = records.get(str(mc_id)) or {}
            r_state = str(rec.get("state") or "")
            pt_since = float(rec.get("pt_fallback_since") or 0)
            last_chk = float(rec.get("last_checked_at") or 0)
            if r_state == "unreleased" and last_chk > 0 and (now - last_chk) < 86400:
                continue
            media = ms.get("media") or {}
            if str(media.get("kind") or "").lower() == "movie":
                try:
                    if int(media.get("year") or 0) > cur_year:
                        continue
                except (TypeError, ValueError):
                    pass
            cd_sec = _reclaim_cooldown_seconds(cfg, int(rec.get("consecutive_misses") or 1))
            if r_state == "pt_fallback" and pt_since > 0 and (now - pt_since) < cd_sec:
                continue
            pri = 0 if not rec else (1 if r_state == "pt_fallback" else 2)
            candidates.append((pri, last_chk, mc_id))

        candidates.sort(key=lambda x: (x[0], x[1], x[2]))
        results = []
        landed = reclaimed = pt_fallback = cloud_matched = skipped_unreleased = 0
        evaluated_slots = 0
        for _, _, mc_id in candidates:
            if evaluated_slots >= max_n:
                break
            try:
                res = await self.evaluate_mc_subscription(mc_id, reason="poll", dry_run=dry_run)
                results.append(res)
                dec = res.get("decision")
                if dec == "unreleased":
                    skipped_unreleased += 1
                    continue
                evaluated_slots += 1
                if dec == "cloud_landed":
                    landed += int(res.get("landed") or 0)
                elif dec == "cloud_reclaimed":
                    reclaimed += 1
                    landed += int(res.get("landed") or 0)
                elif dec == "cloud_ready":
                    cloud_matched += 1
                elif dec == "cloud_reclaim_ready":
                    reclaimed += 1
                    cloud_matched += 1
                elif dec == "pt_fallback":
                    pt_fallback += 1
            except Exception as exc:
                evaluated_slots += 1
                results.append({"mc_sub_id": mc_id, "error": safe_error(exc)})
            if not dry_run and cfg.pace_seconds > 0:
                await asyncio.sleep(min(cfg.pace_seconds, 2.0))

        # Gentle watch-first / upgrade-later rotation (opt-in, max 3 per poll, 6h per-sub cooldown)
        cloud_upgrades = 0
        if not dry_run and cfg.mc_bridge_upgrade_enabled:
            target_rank = _RES_RANK.get(str(cfg.mc_bridge_upgrade_target or "2160p").lower(), 3)
            up_cands = []
            for ms in mc_subs:
                mc_id = int(ms.get("id") or 0)
                st = str(ms.get("status") or "active").lower()
                rec = records.get(str(mc_id)) or {}
                if st == "paused" and not rec.get("paused_by_plugin"):
                    continue
                in_scope, _ = self.is_mc_sub_in_scope(ms, cfg)
                if not in_scope:
                    continue
                if int(rec.get("cloud_landed_count") or 0) <= 0:
                    continue
                if rec.get("upgrade_done") or int(rec.get("best_res_rank") or 0) >= target_rank:
                    continue
                last_up = float(rec.get("last_upgrade_check_at") or 0)
                if last_up > 0 and (now - last_up) < _UPGRADE_CHECK_INTERVAL_SECONDS:
                    continue
                up_cands.append((last_up, mc_id))
            up_cands.sort()
            for _, mc_id in up_cands[:_MAX_UPGRADES_PER_POLL]:
                try:
                    ures = await self.evaluate_mc_upgrade(mc_id, dry_run=False, force=False)
                    if ures.get("decision") == "upgraded":
                        cloud_upgrades += int(ures.get("upgraded") or 0)
                except Exception:
                    pass

        return {
            "enabled": cfg.mc_bridge_enabled,
            "dry_run": dry_run,
            "eligible": len(candidates),
            "checked": len(results),
            "landed": cloud_matched if dry_run else landed,
            "cloud_matched": cloud_matched,
            "reclaimed": reclaimed,
            "pt_fallback": pt_fallback,
            "skipped_unreleased": skipped_unreleased,
            "recovered_paused": recovered_paused,
            "auto_rescans": auto_rescans,
            "cloud_upgrades": cloud_upgrades,
            "pruned_orphans": pruned_orphans,
            "results": results,
        }

    async def on_mc_subscription_event(self, event_kind: str, payload: Any) -> Optional[Dict[str, Any]]:
        """Handle real-time MovieClaw subscription domain events safely with short-window debounce."""
        cfg = await self.get_settings()
        mc_sub_id = getattr(payload, "subscription_id", None)
        if mc_sub_id is None and isinstance(payload, dict):
            mc_sub_id = payload.get("subscription_id")
        if not mc_sub_id:
            return None
        mc_id = int(mc_sub_id)

        # Debounce duplicate rapid-fire events (15s window per (mc_sub_id, event_kind))
        seen = getattr(self, "_mc_event_seen", None)
        if seen is None:
            seen = {}
            self._mc_event_seen = seen
        now = time.monotonic()
        if len(seen) > 256:
            cutoff = now - 60.0
            for k in [k for k, ts in seen.items() if ts < cutoff]:
                seen.pop(k, None)
        ev_key = (mc_id, event_kind)
        if event_kind != "deleted" and (now - seen.get(ev_key, -999.0)) < 15.0:
            return {"mc_sub_id": mc_id, "debounced": True}
        seen[ev_key] = now

        if event_kind == "deleted":
            async with self._mc_lock(mc_id):
                cleaned = await self._delete_mc_record(mc_id)
            return {"mc_sub_id": mc_id, "cleaned": cleaned}

        if event_kind == "fulfilled":
            async with self._mc_lock(mc_id):
                await self._update_mc_record(mc_id, {
                    "state": "completed",
                    "pipeline_stage": "mc_imported",
                    "paused_by_plugin": False,
                    "last_checked_at": int(time.time()),
                    "last_reason": "收到 MC 入库完成事件，爆米花可播",
                })
            return {"mc_sub_id": mc_id, "pipeline_stage": "mc_imported"}

        if event_kind == "download_started":
            async with self._mc_lock(mc_id):
                await self._update_mc_record(mc_id, {
                    "state": "pt_downloading",
                    "paused_by_plugin": False,
                    "last_checked_at": int(time.time()),
                    "last_reason": "收到 MC 开始下载事件，网盘自动让路",
                })
            return {"mc_sub_id": mc_id, "smart_class": "pt_downloading"}

        if not cfg.mc_bridge_enabled:
            return None

        if event_kind in ("created", "more_episodes", "download_stuck"):
            try:
                return await self.evaluate_mc_subscription(
                    mc_id,
                    reason=event_kind,
                    force_cloud=(event_kind == "download_stuck"),
                    bypass_scope=False,
                    dry_run=False,
                )
            except Exception as exc:
                self.log.warning("处理 MC 事件(%s, #%s)失败: %s", event_kind, mc_id, safe_error(exc))
                return {"mc_sub_id": mc_id, "error": safe_error(exc)}

    def dispatch_mc_event_background(self, event_kind: str, payload: Any) -> Optional[asyncio.Task]:
        """Run long-running MC subscription events outside host event-bus timeout (e.g. 30s limit)."""
        mc_sub_id = getattr(payload, "subscription_id", None)
        if mc_sub_id is None and isinstance(payload, dict):
            mc_sub_id = payload.get("subscription_id")
        if not mc_sub_id:
            return None
        mc_id = int(mc_sub_id)
        inflight: Dict[int, asyncio.Task] = getattr(self, "_mc_bg_inflight", None)
        if inflight is None:
            inflight = {}
            self._mc_bg_inflight = inflight
        existing = inflight.get(mc_id)
        if existing is not None and not existing.done():
            return existing

        async def _runner() -> None:
            try:
                await self.on_mc_subscription_event(event_kind, payload)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning("后台处理 MC 事件(%s, #%s)失败: %s", event_kind, mc_id, safe_error(exc))
            finally:
                if inflight.get(mc_id) is task:
                    inflight.pop(mc_id, None)

        task = asyncio.create_task(_runner(), name=f"mc_bridge_{event_kind}_{mc_id}")
        inflight[mc_id] = task
        return task
        return None
