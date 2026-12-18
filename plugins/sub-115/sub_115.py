"""MovieClaw 115 云盘追更订阅插件 (CloudDrive2 Bearer Token 版, v0.2.0).

零本地挂载、零第三方额外依赖：
- 分库：优先直通 MovieClaw 原生 ``subscriptions.preview-download-routing``，严格按 ``is_default`` 兜底
- 防串片：同名动漫/真人剧四道防线（年份校验、双向特征互斥、share/snap 真实文件名预检、关键词/歧义拦截）
- 兜底：``/deliver`` 三档置信度闸门，歧义/低置信/合集包绝不静默进正式库，落入待确认收件箱
- 搬运：CloudDrive2 gRPC-Web API（串行限速、实盘查重、单季隔离/多季自动分目录、可选洗版替换）
- 入库：MovieClaw HOST_OPS 定向目录扫描（严禁触发全库扫描）
"""

import asyncio
import json
import logging
import posixpath
import re
import time
import uuid
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import httpx
from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field

from client_115 import (
    CONFLICT_OVERWRITE,
    CONFLICT_SKIP,
    OFFLINE_ERROR,
    OFFLINE_FINISHED,
    Account115Info,
    Client115,
    Cloud115Error,
    CookieExpiredError,
    extract_magnet_hash,
    normalize_cloud_path,
    validate_safe_delete_path,
)
from sources import (
    SUBTITLE_EXTS,
    VIDEO_EXTS,
    Candidate,
    ShareSnapResult,
    check_115_share_snap,
    contains_other_season,
    detect_anime_signal,
    evaluate_candidate_match,
    extract_candidates_from_text,
    extract_media_specs,
    fetch_tg_channel_with_meta,
    format_target_filename,
    is_ad_or_archive,
    is_collection_pack,
    is_special_episode,
    normalize_title_key,
    parse_raw_title,
    parse_season_episode,
    qr_115_finish,
    qr_115_start,
    qr_115_status,
    sanitize_filename,
    score_media_quality,
    search_pansou,
    test_tg_proxy_latency,
    title_matches_resource,
)

PLUGIN_ID = "sub-115"
VERSION = "0.1.0"

# Split-key PLUGIN_DATA storage (avoids MovieClaw's 64KB single-value hard limit)
KEY_SETTINGS = "settings_v1"
KEY_SUBS_LEGACY = "subscriptions_v1"
KEY_SUB_INDEX = "sub_index_v2"
KEY_TG_CURSORS = "tg_cursors_v1"
KEY_TG_CACHE_LEGACY = "tg_cache_v1"
KEY_TG_CACHE = KEY_TG_CACHE_LEGACY  # Backward-compatible alias for legacy callers/tests
KEY_TG_CACHE_INDEX = "tg_ch_index_v2"
KEY_TG_META = "tg_meta_v1"
KEY_TG_CHANNEL_META = "tg_ch_meta_v1"
KEY_PENDING_INBOX = "pending_inbox_v1"
KEY_LAST_POLL = "last_poll_v1"
KEY_COOKIE_STATUS = "cookie_status_v1"

TG_TITLE_TTL_SECONDS = 7 * 86400

DEFAULT_TG_CHANNELS: List[str] = [
    "GWEB115Push",
    "dianying4k",
    "vip115hot",
    "QukanMovie",
    "Channel_Shares_115",
]

DEFAULT_TG_CHANNEL_NAMES: Dict[str, str] = {
    "GWEB115Push": "GWEB 115Push 更新频道",
    "dianying4k": "4K影视屋(分屋) - 蓝光无损电影",
    "vip115hot": "懒狗集中营 - 115影视分享",
    "QukanMovie": "115影视资源分享频道",
    "Channel_Shares_115": "Shares_115_Channel",
}

logger = logging.getLogger(PLUGIN_ID)


def _sub_key(sub_id: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_.\-]", "_", str(sub_id or ""))
    return f"sub_{safe}"


def _tg_ch_key(channel: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_.\-]", "_", str(channel or "").strip().lower())
    return f"tg_ch_{safe}"


def _is_anime_from_genres(genres: Any, genre_ids: Any = None) -> bool:
    if isinstance(genre_ids, (list, tuple, set)):
        for gid in genre_ids:
            if str(gid).strip() == "16":
                return True
    if isinstance(genres, (list, tuple, set)):
        for g in genres:
            name = str(g.get("name") if isinstance(g, dict) else g or "").strip().lower()
            if name in ("动画", "動畫", "animation", "动漫", "動漫", "anime") or "动画" in name or "animation" in name:
                return True
    return False


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------


class PluginSettings(BaseModel):
    model_config = ConfigDict(extra="ignore")
    cookie_115: str = Field(default="", description="115 Cookie（主鉴权，支持扫码登录自动获取，加密保存）")
    staging_root: str = Field(default="/_mc_staging", description="115 网盘暂存目录（独立目录，严禁填媒体库目录本身）")
    path_prefix_map: str = Field(
        default="",
        description="MovieClaw 路径到 115 网盘路径前缀映射（可选），每行一条：MovieClaw 前缀=115 前缀",
    )
    pansou_url: str = Field(default="", description="PanSou 服务地址，如 http://127.0.0.1:8888")
    pansou_username: str = Field(default="", description="PanSou 用户名（可选）")
    pansou_password: str = Field(default="", description="PanSou 密码（可选）")
    tg_channels: List[str] = Field(default_factory=lambda: list(DEFAULT_TG_CHANNELS), description="Telegram 公开频道用户名列表（不含 @）")
    tg_channel_aliases: Dict[str, str] = Field(default_factory=dict, description="用户手动设置的 TG 频道中文备注（最高优先级，不被自动抓取覆盖）")
    tg_proxy: str = Field(default="", description="TG 独立代理地址（如 http://192.168.1.2:7890；第三方插件无法读取 MovieClaw 系统代理）")
    poll_interval_minutes: int = Field(default=30, ge=5, le=1440, description="自动轮询间隔（分钟）")
    pace_seconds: float = Field(default=1.5, ge=0.0, le=10.0, description="115 写操作限速间隔（秒）")
    max_transfer_per_sync: int = Field(default=10, ge=1, le=100, description="单次轮询/检查最大转存文件配额（防 115 风控）")
    default_best_version: bool = Field(default=False, description="新建订阅默认是否开启洗版（默认关闭）")
    upgrade_size_threshold_mb: int = Field(default=300, ge=0, le=50000, description="同分洗版体积增量阈值（MB）")
    prefer_resolution: str = Field(default="", description="全局分辨率偏好（如 4K / 1080P，留空不限）")
    prefer_source: str = Field(default="", description="全局片源偏好（如 REMUX / BluRay / WEB-DL，留空不限）")
    prefer_chinese_sub: bool = Field(default=False, description="是否优先中文字幕")
    filter_specials: bool = Field(default=True, description="默认过滤 S00/OVA/SP 等特别篇")


class SettingsUpdateBody(BaseModel):
    cookie_115: Optional[str] = None
    staging_root: Optional[str] = None
    path_prefix_map: Optional[str] = None
    pansou_url: Optional[str] = None
    pansou_username: Optional[str] = None
    pansou_password: Optional[str] = None
    tg_channels: Optional[List[str]] = None
    tg_channel_aliases: Optional[Dict[str, str]] = None
    tg_proxy: Optional[str] = None
    poll_interval_minutes: Optional[int] = None
    pace_seconds: Optional[float] = None
    max_transfer_per_sync: Optional[int] = None
    default_best_version: Optional[bool] = None
    upgrade_size_threshold_mb: Optional[int] = None
    prefer_resolution: Optional[str] = None
    prefer_source: Optional[str] = None
    prefer_chinese_sub: Optional[bool] = None
    filter_specials: Optional[bool] = None


class SearchTitleBody(BaseModel):
    query: str = Field(min_length=1, max_length=120)
    kind: Optional[str] = None  # "movie" | "tv" | None


class PreviewRouteBody(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    kind: str = Field(default="tv", pattern=r"^(movie|tv)$")
    year: Optional[int] = None
    tmdb_id: Optional[int] = None
    library_id: Optional[int] = None
    season: int = Field(default=1, ge=1, le=99)


class CreateSubBody(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    kind: str = Field(default="tv", pattern=r"^(movie|tv)$")
    year: Optional[int] = None
    tmdb_id: Optional[int] = None
    poster_url: str = ""
    library_id: Optional[int] = None
    season: int = Field(default=1, ge=1, le=99)
    total_episodes: Optional[int] = None
    mode: str = Field(default="search", pattern=r"^(search|share_watch|oneshot)$")
    share_url: str = ""
    share_password: str = ""
    keywords: List[str] = Field(default_factory=list)
    channels: List[str] = Field(default_factory=list)
    is_anime: bool = False
    has_homonym_conflict: bool = False
    include_keywords: List[str] = Field(default_factory=list)
    exclude_keywords: List[str] = Field(default_factory=list)
    allow_multi_season: bool = False
    best_version: Optional[bool] = None
    filter_specials: Optional[bool] = None


class UpdateSubBody(BaseModel):
    library_id: Optional[int] = None
    season: Optional[int] = Field(default=None, ge=1, le=99)
    total_episodes: Optional[int] = None
    mode: Optional[str] = Field(default=None, pattern=r"^(search|share_watch|oneshot)$")
    status: Optional[str] = Field(default=None, pattern=r"^(active|paused|completed)$")
    share_url: Optional[str] = None
    share_password: Optional[str] = None
    keywords: Optional[List[str]] = None
    channels: Optional[List[str]] = None
    is_anime: Optional[bool] = None
    has_homonym_conflict: Optional[bool] = None
    include_keywords: Optional[List[str]] = None
    exclude_keywords: Optional[List[str]] = None
    allow_multi_season: Optional[bool] = None
    best_version: Optional[bool] = None
    filter_specials: Optional[bool] = None
    clear_error: bool = False


class QrStartBody(BaseModel):
    app: str = Field(default="wechatmini", description="115 登录端类型（wechatmini/alipaymini/tv/web/qandroid/harmony）")


class DeliverBody(BaseModel):
    text: str = Field(..., description="包含 115 分享链接、magnet 磁力或 ed2k 链接的原始文本或纯链接")
    title: str = Field(default="", description="可选片名（留空自动提取并匹配 TMDB）")
    media_type: str = Field(default="", description="可选 movie 或 tv（留空自动识别）")
    season: int = Field(default=1, ge=1, le=99)
    mode: str = Field(default="oneshot", description="oneshot=仅转存一次，share_watch=持续追更该分享链接")
    library_id: Optional[str] = Field(default=None, description="可选目标媒体库 ID（留空自动分库）")


class InboxConfirmBody(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    kind: str = Field(default="tv", pattern=r"^(movie|tv)$")
    year: Optional[int] = None
    tmdb_id: Optional[int] = None
    poster_url: str = ""
    is_anime: bool = False
    library_id: Optional[int] = None
    season: int = Field(default=1, ge=1, le=99)
    mode: str = Field(default="oneshot", pattern=r"^(oneshot|share_watch|search)$")
    allow_multi_season: bool = False


# ---------------------------------------------------------------------------
# Path mapping & target folder helpers
# ---------------------------------------------------------------------------


def parse_root_map(raw: str) -> List[tuple]:
    pairs: List[tuple] = []
    for line in (raw or "").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        mc_prefix, cloud_prefix = line.split("=", 1)
        mc_p = normalize_cloud_path(mc_prefix.strip())
        cloud_p_raw = cloud_prefix.strip()
        cloud_p = normalize_cloud_path(cloud_p_raw) if cloud_p_raw else "/"
        pairs.append((mc_p, cloud_p))
    pairs.sort(key=lambda item: len(item[0]), reverse=True)
    return pairs


def map_mc_to_cloud_path_ex(mc_path: str, root_map_raw: str) -> tuple[str, bool]:
    """Return ``(mapped_115_path, matched_rule)``."""
    norm = normalize_cloud_path(mc_path)
    pairs = parse_root_map(root_map_raw)
    for mc_p, cloud_p in pairs:
        if norm == mc_p:
            return cloud_p, True
        if norm.startswith(mc_p + "/"):
            suffix = norm[len(mc_p) :]
            if cloud_p == "/":
                return normalize_cloud_path(suffix), True
            return normalize_cloud_path(cloud_p + suffix), True
    return norm, (len(pairs) == 0)


def map_mc_to_cloud_path(mc_path: str, root_map_raw: str) -> str:
    mapped, _ = map_mc_to_cloud_path_ex(mc_path, root_map_raw)
    return mapped


def build_entry_dir_name(title: str, year: Optional[int], tmdb_id: Optional[int] = None) -> str:
    clean = sanitize_filename(title) or "Untitled"
    base = f"{clean} ({year})" if year else clean
    if tmdb_id:
        return f"{base} {{tmdb-{tmdb_id}}}"
    return base


def _trim_json_list(items: List[Dict[str, Any]], max_bytes: int = 48000, max_items: int = 160) -> List[Dict[str, Any]]:
    """Keep a PLUGIN_DATA JSON list safely below MovieClaw's 64KB single-value limit."""
    trimmed = list(items[:max_items])
    while trimmed and len(json.dumps(trimmed, ensure_ascii=False).encode("utf-8")) > max_bytes:
        trimmed.pop()
    return trimmed


def _trim_tg_cache(items: List[Dict[str, Any]], max_bytes: int = 48000, max_items: int = 200) -> List[Dict[str, Any]]:
    return _trim_json_list(items, max_bytes=max_bytes, max_items=max_items)





def _clean_str_list(values: Optional[List[str]]) -> List[str]:
    out: List[str] = []
    for v in values or []:
        s = str(v or "").strip()
        if s and s not in out:
            out.append(s)
    return out


# ---------------------------------------------------------------------------
# Core Subscription Engine (decoupled from SDK wrapper for clean unit tests)
# ---------------------------------------------------------------------------


class SubEngine:
    """Orchestrates discovery, 4-defense anti-mismatch, 115 Cookie staging/upgrade/move, and MovieClaw scan."""

    def __init__(
        self,
        store: Any,
        ops: Any,
        *,
        http_client: Optional[httpx.AsyncClient] = None,
        client_115_factory: Any = None,
        emit_event: Any = None,
        log: Optional[logging.Logger] = None,
    ) -> None:
        self.store = store
        self.ops = ops
        self.http_client = http_client
        self.client_115_factory = client_115_factory
        self.emit_event = emit_event
        self.log = log or logger
        self._poll_lock = asyncio.Lock()
        self._store_lock = asyncio.Lock()
        self._qr_sessions: Dict[str, Dict[str, Any]] = {}
        self._detail_cache: Dict[str, tuple[float, Dict[str, Any]]] = {}

    async def _store_delete(self, key: str) -> None:
        delete_fn = getattr(self.store, "delete", None)
        if callable(delete_fn):
            await delete_fn(key)
        else:
            await self.store.set(key, None, secret=False)

    # ------------------------------------------------------------------
    # Settings
    # ------------------------------------------------------------------

    async def get_settings(self) -> PluginSettings:
        raw = await self.store.get(KEY_SETTINGS, default={}) or {}
        return PluginSettings.model_validate(raw)

    async def save_settings(self, update: SettingsUpdateBody) -> PluginSettings:
        current = await self.get_settings()
        patch = update.model_dump(exclude_none=True)
        cookie_changed = False
        if patch.get("cookie_115") == "***":
            patch.pop("cookie_115", None)
        elif "cookie_115" in patch and patch["cookie_115"] != current.cookie_115:
            cookie_changed = True
        if patch.get("pansou_password") == "***":
            patch.pop("pansou_password", None)
        if "tg_channels" in patch:
            cleaned_chs: List[str] = []
            aliases = dict(patch.get("tg_channel_aliases") if "tg_channel_aliases" in patch else current.tg_channel_aliases)
            for raw_entry in patch["tg_channels"]:
                line = str(raw_entry or "").strip()
                if not line:
                    continue
                if "=" in line:
                    raw_ch, alias_val = line.split("=", 1)
                    ch = raw_ch.strip().lstrip("@").split("/")[-1]
                    alias_clean = alias_val.strip()[:40]
                    if ch:
                        if ch not in cleaned_chs:
                            cleaned_chs.append(ch)
                        if alias_clean:
                            aliases[ch] = alias_clean
                else:
                    ch = line.lstrip("@").split("/")[-1]
                    if ch and ch not in cleaned_chs:
                        cleaned_chs.append(ch)
            patch["tg_channels"] = cleaned_chs
            patch["tg_channel_aliases"] = {k: v.strip()[:40] for k, v in aliases.items() if k and v and v.strip()}
        elif "tg_channel_aliases" in patch:
            patch["tg_channel_aliases"] = {
                str(k).strip().lstrip("@"): str(v).strip()[:40]
                for k, v in patch["tg_channel_aliases"].items()
                if k and str(v or "").strip()
            }
        merged = current.model_copy(update=patch)
        await self.store.set(KEY_SETTINGS, merged.model_dump(), secret=True)
        if cookie_changed:
            await self.store.set(
                KEY_COOKIE_STATUS,
                {
                    "valid": None,
                    "user_id": "",
                    "user_name": "",
                    "checked_at": 0,
                    "error": "",
                    "alerted": False,
                },
                secret=False,
            )
        return merged

    # ------------------------------------------------------------------
    # Split-key Subscription Storage (with legacy subscriptions_v1 migration)
    # ------------------------------------------------------------------

    async def _ensure_subs_migrated(self) -> List[str]:
        idx = await self.store.get(KEY_SUB_INDEX, default=None)
        if isinstance(idx, list):
            return [str(x) for x in idx if x]
        legacy = await self.store.get(KEY_SUBS_LEGACY, default=None)
        if isinstance(legacy, dict) and legacy:
            ids: List[str] = []
            for sid, sub in legacy.items():
                if not isinstance(sub, dict):
                    continue
                sid_s = str(sub.get("id") or sid)
                sub["id"] = sid_s
                await self.store.set(_sub_key(sid_s), sub, secret=False)
                ids.append(sid_s)
            await self.store.set(KEY_SUB_INDEX, ids, secret=False)
            await self._store_delete(KEY_SUBS_LEGACY)
            self.log.info("已将 %d 条旧订阅平滑迁移至分键存储", len(ids))
            return ids
        await self.store.set(KEY_SUB_INDEX, [], secret=False)
        return []

    async def list_subs(self) -> List[Dict[str, Any]]:
        async with self._store_lock:
            ids = await self._ensure_subs_migrated()
        items: List[Dict[str, Any]] = []
        for sid in ids:
            sub = await self.store.get(_sub_key(sid), default=None)
            if isinstance(sub, dict):
                items.append(sub)
        items.sort(key=lambda x: x.get("created_at", 0), reverse=True)
        return items

    async def get_sub(self, sub_id: str) -> Optional[Dict[str, Any]]:
        async with self._store_lock:
            await self._ensure_subs_migrated()
        sub = await self.store.get(_sub_key(sub_id), default=None)
        return sub if isinstance(sub, dict) else None

    async def save_sub(self, sub: Dict[str, Any]) -> Dict[str, Any]:
        sid = str(sub["id"])
        # Cap per-sub lists so one single subscription can never approach 64KB
        if isinstance(sub.get("tried_urls"), list) and len(sub["tried_urls"]) > 120:
            sub["tried_urls"] = sub["tried_urls"][-120:]
        if isinstance(sub.get("landed_files"), list) and len(sub["landed_files"]) > 400:
            sub["landed_files"] = sub["landed_files"][-400:]
        async with self._store_lock:
            ids = await self._ensure_subs_migrated()
            await self.store.set(_sub_key(sid), sub, secret=False)
            if sid not in ids:
                ids.append(sid)
                await self.store.set(KEY_SUB_INDEX, ids, secret=False)
        return sub

    async def delete_sub(self, sub_id: str) -> bool:
        async with self._store_lock:
            ids = await self._ensure_subs_migrated()
            existed = sub_id in ids
            if existed:
                ids = [x for x in ids if x != sub_id]
                await self.store.set(KEY_SUB_INDEX, ids, secret=False)
            await self._store_delete(_sub_key(sub_id))
        return existed

    # ------------------------------------------------------------------
    # Pending Inbox Storage (Scheme A fallback for /deliver)
    # ------------------------------------------------------------------

    async def list_pending_inbox(self) -> List[Dict[str, Any]]:
        items = await self.store.get(KEY_PENDING_INBOX, default=[]) or []
        return [it for it in items if isinstance(it, dict)]

    async def add_pending_inbox(self, entry: Dict[str, Any]) -> Dict[str, Any]:
        async with self._store_lock:
            items = await self.list_pending_inbox()
            items.insert(0, entry)
            trimmed = _trim_json_list(items, max_bytes=48000, max_items=40)
            await self.store.set(KEY_PENDING_INBOX, trimmed, secret=False)
        return entry

    async def remove_pending_inbox(self, item_id: str) -> Optional[Dict[str, Any]]:
        async with self._store_lock:
            items = await self.list_pending_inbox()
            found = None
            kept: List[Dict[str, Any]] = []
            for it in items:
                if it.get("id") == item_id and found is None:
                    found = it
                else:
                    kept.append(it)
            if found is not None:
                await self.store.set(KEY_PENDING_INBOX, kept, secret=False)
        return found

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _make_115(self, settings: PluginSettings) -> Client115:
        if self.client_115_factory:
            return self.client_115_factory(settings)
        return Client115(
            settings.cookie_115,
            pace_seconds=settings.pace_seconds,
        )

    async def get_cookie_status(self) -> Dict[str, Any]:
        raw = await self.store.get(KEY_COOKIE_STATUS, default=None)
        if isinstance(raw, dict):
            return raw
        return {
            "valid": None,
            "user_id": "",
            "user_name": "",
            "checked_at": 0,
            "error": "",
            "alerted": False,
        }

    async def _record_cookie_expired(self, reason: str, *, notify: bool = True) -> Dict[str, Any]:
        prev = await self.get_cookie_status()
        already_alerted = bool(prev.get("alerted"))
        status = {
            "valid": False,
            "user_id": prev.get("user_id") or "",
            "user_name": prev.get("user_name") or "",
            "checked_at": int(time.time()),
            "error": reason or "115 Cookie 已失效，请重新扫码登录",
            "alerted": True if (notify or already_alerted) else False,
        }
        await self.store.set(KEY_COOKIE_STATUS, status, secret=False)
        if notify and not already_alerted:
            await self._notify(
                f"{PLUGIN_ID}.error",
                {"title": "115 Cookie 已失效", "reason": f"{status['error']}，请打开插件设置重新扫码登录"},
            )
        return status

    async def check_and_update_cookie_status(
        self,
        settings: Optional[PluginSettings] = None,
        *,
        notify_on_invalid: bool = False,
        check_staging: bool = False,
    ) -> Dict[str, Any]:
        cfg = settings or await self.get_settings()
        if not cfg.cookie_115.strip():
            status = {
                "valid": False,
                "user_id": "",
                "user_name": "",
                "checked_at": int(time.time()),
                "error": "尚未配置 115 Cookie",
                "alerted": False,
            }
            await self.store.set(KEY_COOKIE_STATUS, status, secret=False)
            return status

        c115 = self._make_115(cfg)
        try:
            info = await c115.check_cookie()
            if not info.valid:
                return await self._record_cookie_expired(
                    info.error or "115 Cookie 已失效",
                    notify=notify_on_invalid,
                )
            staging_exists = None
            if check_staging:
                staging_exists = await c115.find_file_by_path(cfg.staging_root, use_cache=False) is not None
            status = {
                "valid": True,
                "user_id": info.user_id,
                "user_name": info.user_name,
                "checked_at": int(time.time()),
                "error": "",
                "alerted": False,
            }
            await self.store.set(KEY_COOKIE_STATUS, status, secret=False)
            if check_staging:
                return {**status, "staging_exists": staging_exists}
            return status
        except CookieExpiredError as exc:
            return await self._record_cookie_expired(str(exc), notify=notify_on_invalid)
        finally:
            await c115.close()

    async def _http(self) -> tuple:
        if self.http_client is not None:
            return self.http_client, False
        return httpx.AsyncClient(timeout=25.0), True

    async def _notify(self, event_name: str, payload: Dict[str, Any]) -> None:
        if not self.emit_event:
            return
        try:
            await self.emit_event(event_name, payload)
        except Exception as exc:
            self.log.debug("发送通知事件失败 (%s): %s", event_name, exc)

    async def _fetch_title_details_cached(self, title_ref: str) -> Dict[str, Any]:
        if not title_ref:
            return {}
        now = time.time()
        cached = self._detail_cache.get(title_ref)
        if cached and (now - cached[0]) < 600:
            return cached[1]
        try:
            res = await self.ops.call("discover.get-title-details", {"title_ref": title_ref})
            if isinstance(res, dict):
                self._detail_cache[title_ref] = (now, res)
                if len(self._detail_cache) > 120:
                    self._detail_cache.pop(next(iter(self._detail_cache)))
                return res
        except Exception as exc:
            self.log.debug("拉取作品详情失败 (%s): %s", title_ref, exc)
        return {}

    async def search_tmdb_titles(self, query: str, kind: Optional[str] = None) -> List[Dict[str, Any]]:
        """Call MovieClaw search.titles and enrich with tmdb_id, year, is_anime, and homonym conflict flag."""
        found = await self.ops.call(
            "search.titles",
            {"query": query.strip(), "provider": "tmdb", "save_history": False},
        )
        titles = (found.get("titles") if isinstance(found, dict) else []) or []
        if kind in ("movie", "tv"):
            titles = [t for t in titles if (t.get("media_type") or t.get("kind")) == kind]

        normalized: List[Dict[str, Any]] = []
        for t in titles[:12]:
            if not isinstance(t, dict):
                continue
            item = dict(t)
            if not item.get("year") and item.get("release_year"):
                item["year"] = item["release_year"]
            if not item.get("media_type") and item.get("kind"):
                item["media_type"] = item["kind"]
            if not item.get("tmdb_id"):
                raw_id = item.get("external_id") or item.get("id") or ""
                if str(raw_id).isdigit():
                    item["tmdb_id"] = int(raw_id)
                elif isinstance(item.get("title_ref"), str):
                    parts = item["title_ref"].split(":")
                    if parts and parts[-1].isdigit():
                        item["tmdb_id"] = int(parts[-1])
            item["is_anime"] = bool(
                item.get("is_anime")
                or _is_anime_from_genres(item.get("genres"), item.get("genre_ids"))
            )
            normalized.append(item)

        # Count normalized titles to spot homonym conflicts (e.g., 雪中悍刀行 anime vs live-action)
        title_counts: Dict[str, int] = {}
        for it in normalized:
            k = normalize_title_key(it.get("title") or it.get("name") or "")
            if k:
                title_counts[k] = title_counts.get(k, 0) + 1

        # Enrich top items lacking genres or involved in homonym conflicts via discover.get-title-details
        to_enrich = [
            it for it in normalized[:6]
            if it.get("title_ref") and (not it.get("genres") or title_counts.get(normalize_title_key(it.get("title") or ""), 0) > 1)
        ]
        if to_enrich:
            details_list = await asyncio.gather(
                *(self._fetch_title_details_cached(str(it["title_ref"])) for it in to_enrich),
                return_exceptions=True,
            )
            for it, det in zip(to_enrich, details_list):
                if not isinstance(det, dict) or not det:
                    continue
                t_obj = det.get("title") if isinstance(det.get("title"), dict) else {}
                meta_obj = det.get("metadata") if isinstance(det.get("metadata"), dict) else {}
                genres = t_obj.get("genres") or det.get("genres") or it.get("genres") or []
                genre_ids = t_obj.get("genre_ids") or det.get("genre_ids") or it.get("genre_ids")
                if genres:
                    it["genres"] = genres
                if _is_anime_from_genres(genres, genre_ids):
                    it["is_anime"] = True
                if meta_obj.get("aliases"):
                    it["aliases"] = meta_obj["aliases"]

        # Flag homonym conflict when same normalized title appears with both anime and live-action (or multiple TV entries)
        by_norm: Dict[str, List[Dict[str, Any]]] = {}
        for it in normalized:
            k = normalize_title_key(it.get("title") or it.get("name") or "")
            if k:
                by_norm.setdefault(k, []).append(it)
        for grp in by_norm.values():
            anime_flags = {bool(x.get("is_anime")) for x in grp}
            conflict = len(anime_flags) > 1 or (len(grp) > 1 and len({x.get("tmdb_id") for x in grp if x.get("tmdb_id")}) > 1)
            for x in grp:
                x["has_homonym_conflict"] = conflict

        return normalized

    # ------------------------------------------------------------------
    # MovieClaw Native Auto-Routing (subscriptions.preview-download-routing first!)
    # ------------------------------------------------------------------

    async def resolve_auto_library(
        self,
        title: str,
        kind: str,
        year: Optional[int] = None,
        tmdb_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Use MovieClaw's native ``subscriptions.preview-download-routing`` (direct by tmdb_id)
        with safe fallback to ``dl.resolve-target`` (never blindly selecting ``pool[0]``).
        """
        clean_title = (title or "").strip()
        norm_kind = kind if kind in ("movie", "tv") else "tv"

        # 1. Preferred path when tmdb_id is known: direct collection-scope routing (works with ZERO downloaders!)
        if tmdb_id:
            try:
                q_params: Dict[str, Any] = {
                    "kind": norm_kind,
                    "tmdb_id": int(tmdb_id),
                }
                if clean_title:
                    q_params["title"] = clean_title
                if year:
                    try:
                        q_params["year"] = int(year)
                    except (TypeError, ValueError):
                        pass
                res = await self.ops.call("subscriptions.preview-download-routing", q_params)
                if isinstance(res, dict) and res.get("library_id"):
                    return {
                        "library_id": int(res["library_id"]),
                        "library_name": str(res.get("library_name") or ""),
                        "route_matched": bool(res.get("route_matched")),
                        "route_reason": str(res.get("route_reason") or ""),
                        "entry_dir": res.get("entry_dir"),
                        "source": "subscriptions.preview-download-routing",
                        "warning": "",
                    }
            except Exception as exc:
                self.log.debug("subscriptions.preview-download-routing 调用失败 (%s, tmdb=%s): %s", clean_title, tmdb_id, exc)

        # 2. Fallback: dl.resolve-target (strict verification only — NEVER blindly confirm pool[0]!)
        if clean_title:
            base_payload: Dict[str, Any] = {
                "kind": norm_kind,
                "title": clean_title,
                "hint": clean_title,
            }
            if year:
                try:
                    base_payload["year"] = int(year)
                except (TypeError, ValueError):
                    pass

            attempts: List[Dict[str, Any]] = []
            if tmdb_id:
                try:
                    with_id = dict(base_payload)
                    with_id["selected_tmdb_id"] = int(tmdb_id)
                    with_id["selected_kind"] = norm_kind
                    attempts.append(with_id)
                except (TypeError, ValueError):
                    pass
            attempts.append(base_payload)

            for payload in attempts:
                try:
                    res = await self.ops.call("dl.resolve-target", payload)
                except Exception as exc:
                    self.log.debug("dl.resolve-target 调用失败 (%s): %s", clean_title, exc)
                    continue
                if not isinstance(res, dict):
                    continue
                if res.get("status") == "ready" and res.get("library_id"):
                    # Guard: if caller gave a specific tmdb_id, reject ready result for a DIFFERENT tmdb_id!
                    if tmdb_id and res.get("tmdb_id") and int(res["tmdb_id"]) != int(tmdb_id):
                        self.log.warning(
                            "dl.resolve-target 收敛到不同作品 (want=%s, got=%s)，拒绝误用该分库结果",
                            tmdb_id,
                            res.get("tmdb_id"),
                        )
                        continue
                    return {
                        "library_id": int(res["library_id"]),
                        "library_name": str(res.get("library_name") or ""),
                        "route_matched": bool(res.get("route_matched")),
                        "route_reason": str(res.get("route_reason") or ""),
                        "entry_dir": res.get("entry_dir"),
                        "source": "dl.resolve-target",
                        "warning": "",
                    }
                # Only confirm ambiguous candidate if EXACT tmdb_id matches, or unique exact normalized title match
                cands = res.get("candidates") or []
                if res.get("status") == "ambiguous" and cands and "selected_tmdb_id" not in payload:
                    same_kind = [c for c in cands if isinstance(c, dict) and c.get("kind") == norm_kind]
                    picked_cand = None
                    if tmdb_id:
                        picked_cand = next((c for c in same_kind if str(c.get("tmdb_id")) == str(tmdb_id)), None)
                    else:
                        want_norm = normalize_title_key(clean_title)
                        exact = [c for c in same_kind if normalize_title_key(c.get("title") or "") == want_norm]
                        if year and len(exact) > 1:
                            exact = [c for c in exact if c.get("year") and abs(int(c["year"]) - int(year)) <= 1]
                        if len(exact) == 1:
                            picked_cand = exact[0]
                    if picked_cand and picked_cand.get("tmdb_id"):
                        try:
                            confirm_payload = dict(base_payload)
                            confirm_payload["selected_tmdb_id"] = int(picked_cand["tmdb_id"])
                            confirm_payload["selected_kind"] = picked_cand.get("kind") or norm_kind
                            res2 = await self.ops.call("dl.resolve-target", confirm_payload)
                            if isinstance(res2, dict) and res2.get("status") == "ready" and res2.get("library_id"):
                                return {
                                    "library_id": int(res2["library_id"]),
                                    "library_name": str(res2.get("library_name") or ""),
                                    "route_matched": bool(res2.get("route_matched")),
                                    "route_reason": str(res2.get("route_reason") or ""),
                                    "entry_dir": res2.get("entry_dir"),
                                    "source": "dl.resolve-target",
                                    "warning": "",
                                }
                        except Exception as exc:
                            self.log.debug("dl.resolve-target 二次确认失败 (%s): %s", clean_title, exc)

        return {
            "library_id": None,
            "library_name": "",
            "route_matched": False,
            "route_reason": "未命中 MovieClaw 自动分库，将回落默认媒体库",
            "entry_dir": None,
            "source": "default_fallback",
            "warning": "未能通过 MovieClaw 路由接口确认目标库",
        }

    async def resolve_auto_library_id(
        self,
        title: str,
        kind: str,
        year: Optional[int] = None,
        tmdb_id: Optional[int] = None,
    ) -> Optional[int]:
        """Backward-compatible helper returning only ``library_id``."""
        info = await self.resolve_auto_library(title, kind, year=year, tmdb_id=tmdb_id)
        return info.get("library_id")

    async def _list_mc_libraries(self) -> List[Dict[str, Any]]:
        libs_raw = await self.ops.call("library.list", {"scope": "all"})
        libs = libs_raw.get("items") if isinstance(libs_raw, dict) else libs_raw
        return [lb for lb in (libs or []) if isinstance(lb, dict)]

    @staticmethod
    def _pick_library_root(chosen: Dict[str, Any]) -> tuple[str, bool]:
        """Pick primary cloud folder (``is_primary=True`` first), falling back to ``primary_root``."""
        cloud_folders = chosen.get("cloud_folders") or []
        if cloud_folders:
            primary_cf = next((f for f in cloud_folders if isinstance(f, dict) and f.get("is_primary")), None)
            picked_cf = primary_cf or cloud_folders[0]
            if isinstance(picked_cf, dict):
                p = picked_cf.get("display_path") or picked_cf.get("path") or ""
                if p:
                    return p, True
        primary_root = chosen.get("primary_root") or ""
        if primary_root:
            return str(primary_root), False
        root_paths = chosen.get("root_paths") or []
        if root_paths:
            return str(root_paths[0]), False
        return "", False

    async def resolve_target_paths(
        self, sub: Dict[str, Any], settings: PluginSettings, *, allow_missing_root: bool = False
    ) -> Dict[str, Any]:
        """Resolve MovieClaw library, MC root, entry_dir (aligned with MovieClaw template), and 115 path."""
        libs = await self._list_mc_libraries()
        kind = sub.get("kind") or "tv"

        chosen = None
        route_info: Dict[str, Any] = {
            "route_matched": sub.get("route_matched"),
            "route_reason": sub.get("route_reason") or "",
            "entry_dir": None,
            "source": "manual" if sub.get("library_id") and not sub.get("auto_library", True) else "auto",
        }
        wanted_id = sub.get("library_id")
        if wanted_id is None:
            route_info = await self.resolve_auto_library(
                sub.get("title") or "",
                kind,
                year=sub.get("year"),
                tmdb_id=sub.get("tmdb_id"),
            )
            wanted_id = route_info.get("library_id")

        if wanted_id is not None:
            chosen = next((lb for lb in libs if lb.get("id") == wanted_id), None)

        fallback_warning = ""
        if chosen is None:
            # Strict fallback order: is_default=True -> same kind with empty match_rules -> same kind first
            same_kind = [lb for lb in libs if lb.get("kind") == kind]
            chosen = next((lb for lb in same_kind if lb.get("is_default")), None)
            if chosen is None:
                chosen = next((lb for lb in same_kind if not (lb.get("match_rules") or [])), None)
            if chosen is None and same_kind:
                chosen = same_kind[0]
                fallback_warning = f"未找到默认库，临时回退到「{chosen.get('name')}」"
            elif chosen is not None and not route_info.get("route_reason"):
                route_info["route_reason"] = f"未命中收藏范围，回落默认库「{chosen.get('name')}」"
                route_info["route_matched"] = False
        if chosen is None and libs:
            chosen = libs[0]
            fallback_warning = f"无同类型库，回退到「{chosen.get('name')}」"
        if not chosen:
            if allow_missing_root:
                return {
                    "library_id": None,
                    "library_name": "",
                    "mc_entry_path": "",
                    "cloud_entry_path": "",
                    "dest_dir": "",
                    "route_matched": False,
                    "route_reason": "MovieClaw 中尚未创建任何媒体库",
                    "mapping_ok": False,
                    "is_cloud_folder": False,
                    "warning": "MovieClaw 中未找到可用的媒体库",
                }
            raise Cloud115Error("MovieClaw 中未找到可用的媒体库")

        mc_root, is_cloud = self._pick_library_root(chosen)
        if not mc_root:
            warn_msg = f"媒体库「{chosen.get('name')}」未绑定 115 网盘目录或根路径"
            if allow_missing_root:
                return {
                    "library_id": chosen["id"],
                    "library_name": chosen.get("name") or "",
                    "mc_entry_path": "",
                    "cloud_entry_path": "",
                    "dest_dir": "",
                    "route_matched": route_info.get("route_matched"),
                    "route_reason": route_info.get("route_reason") or "",
                    "mapping_ok": False,
                    "is_cloud_folder": False,
                    "warning": warn_msg,
                }
            raise Cloud115Error(warn_msg)

        # Align entry folder name with MovieClaw's rendered entry_dir when available!
        mc_entry_dir = route_info.get("entry_dir")
        if isinstance(mc_entry_dir, str) and mc_entry_dir.strip():
            entry_dir_name = posixpath.basename(normalize_cloud_path(mc_entry_dir))
        else:
            entry_dir_name = build_entry_dir_name(
                sub["title"], sub.get("year"), sub.get("tmdb_id")
            )

        mc_entry_path = normalize_cloud_path(posixpath.join(mc_root, entry_dir_name))
        cloud_entry_path, mapping_ok = map_mc_to_cloud_path_ex(mc_entry_path, settings.path_prefix_map)
        if kind == "tv":
            season = int(sub.get("season") or 1)
            dest_dir = normalize_cloud_path(posixpath.join(cloud_entry_path, f"Season {season:02d}"))
        else:
            dest_dir = cloud_entry_path

        warnings = [w for w in (fallback_warning,) if w]
        if not mapping_ok:
            warnings.append(f"路径「{mc_entry_path}」未命中路径前缀映射规则")

        return {
            "library_id": chosen["id"],
            "library_name": chosen.get("name") or "",
            "mc_entry_path": mc_entry_path,
            "cloud_entry_path": cloud_entry_path,
            "dest_dir": dest_dir,
            "route_matched": route_info.get("route_matched"),
            "route_reason": route_info.get("route_reason") or "",
            "mapping_ok": mapping_ok,
            "is_cloud_folder": is_cloud,
            "warning": "；".join(warnings),
        }

    async def preview_route(self, body: PreviewRouteBody) -> Dict[str, Any]:
        """Read-only route & destination path preview for #dock and #subDetailPanel."""
        settings = await self.get_settings()
        pseudo_sub = {
            "title": body.title.strip(),
            "kind": body.kind,
            "year": body.year,
            "tmdb_id": body.tmdb_id,
            "library_id": body.library_id,
            "auto_library": body.library_id is None,
            "season": body.season,
        }
        info = await self.resolve_target_paths(pseudo_sub, settings, allow_missing_root=True)
        if body.library_id is not None and not info.get("route_reason"):
            info["route_reason"] = f"已手动指定媒体库「{info.get('library_name') or body.library_id}」"
        return info

    # ------------------------------------------------------------------
    # Cloud Baseline & Ingestion (Multi-season safe + Optional best_version upgrade)
    # ------------------------------------------------------------------

    async def _scan_cloud_baseline(
        self,
        c115: Client115,
        cloud_entry_path: str,
        kind: str,
        default_season: int,
        settings: PluginSettings,
    ) -> Dict[str, Dict[str, Any]]:
        """Inspect existing landed files on 115 under ``cloud_entry_path`` to avoid redundant transfers."""
        baseline: Dict[str, Dict[str, Any]] = {}
        try:
            exists = await c115.find_file_by_path(cloud_entry_path)
            if not exists:
                return baseline
            existing_files = await c115.walk_files(cloud_entry_path, max_depth=2)
        except CookieExpiredError:
            raise
        except Exception:
            return baseline

        for ef in existing_files:
            ext = posixpath.splitext(ef.name)[1].lower()
            if ext not in VIDEO_EXTS:
                continue
            _, sc, _ = score_media_quality(
                ef.name,
                ef.size,
                prefer_resolution=settings.prefer_resolution,
                prefer_source=settings.prefer_source,
                prefer_chinese_sub=settings.prefer_chinese_sub,
            )
            if kind == "tv":
                parsed = parse_season_episode(ef.full_path, default_season=default_season)
                if not parsed:
                    continue
                s_num, e_num = parsed
                key = f"S{s_num:02d}E{e_num:02d}"
            else:
                key = "MOVIE"
            cur = baseline.get(key)
            if cur is None or (sc, ef.size) > (cur["score"], cur["size"]):
                baseline[key] = {"id": ef.id, "path": ef.full_path, "size": ef.size, "score": sc, "name": ef.name}
        return baseline

    async def _ingest_staging_files(
        self,
        c115: Client115,
        sub: Dict[str, Any],
        staging_dir: str,
        target_info: Dict[str, Any],
        settings: PluginSettings,
        *,
        stats: Optional[Dict[str, int]] = None,
        remaining_quota: Optional[int] = None,
    ) -> List[str]:
        """Inspect staging dir, filter ads/archives/specials/other-season, diff against cloud baseline,
        optionally upgrade (best_version), rename & move into dynamic per-season dirs."""
        diag = stats if stats is not None else {}

        def _bump(key: str, n: int = 1) -> None:
            diag[key] = diag.get(key, 0) + n

        all_files = await c115.walk_files(staging_dir)
        kind = sub.get("kind", "tv")
        default_season = int(sub.get("season") or 1)
        allow_multi_season = bool(sub.get("allow_multi_season", False))
        best_version = bool(sub.get("best_version", False))
        filter_specials = settings.filter_specials if sub.get("filter_specials") is None else bool(sub.get("filter_specials"))

        landed_eps = set(sub.get("landed_episodes") or [])
        landed_keys = set(sub.get("landed_files") or [])
        ep_scores: Dict[str, Dict[str, Any]] = dict(sub.get("episode_scores") or {})

        videos = []
        subtitles_by_stem: Dict[str, List[Any]] = {}
        for f in all_files:
            ext = posixpath.splitext(f.name)[1].lower()
            if ext in SUBTITLE_EXTS:
                stem = posixpath.splitext(f.name)[0].lower()
                subtitles_by_stem.setdefault(stem, []).append(f)
                continue
            if is_ad_or_archive(f.name, f.size, kind=kind):
                _bump("ad_or_small")
                continue
            if kind == "tv" and filter_specials and is_special_episode(f.name):
                _bump("special_filtered")
                continue
            if ext in VIDEO_EXTS:
                videos.append(f)

        if not videos:
            return []

        cloud_entry_path = target_info["cloud_entry_path"]

        # Scan real 115 target directory baseline before moving (prevents duplicate transfer!)
        cloud_baseline = await self._scan_cloud_baseline(c115, cloud_entry_path, kind, default_season, settings)
        if kind == "tv":
            for ep_tag, info in cloud_baseline.items():
                landed_eps.add(ep_tag)
                if ep_tag not in ep_scores:
                    ep_scores[ep_tag] = info
        elif "MOVIE" in cloud_baseline and "MOVIE" not in ep_scores:
            ep_scores["MOVIE"] = cloud_baseline["MOVIE"]

        # For movies: pick highest quality score (then largest size) single best video file
        if kind == "movie":
            scored_movies = []
            for vf in videos:
                ok_q, q_score, _ = score_media_quality(
                    vf.name,
                    vf.size,
                    prefer_resolution=settings.prefer_resolution,
                    prefer_source=settings.prefer_source,
                    prefer_chinese_sub=settings.prefer_chinese_sub,
                )
                if ok_q:
                    scored_movies.append((q_score, vf.size, vf))
            if not scored_movies:
                return []
            scored_movies.sort(key=lambda x: (x[0], x[1]), reverse=True)
            videos = [scored_movies[0][2]]

        threshold_bytes = int(settings.upgrade_size_threshold_mb) * 1024 * 1024
        quota = remaining_quota if remaining_quota is not None else int(settings.max_transfer_per_sync)

        # Group files by their actual target destination folder (dynamic Season XX for multi-season!)
        renames: List[tuple] = []
        moves_by_dest: Dict[str, List[str]] = {}
        move_names_by_dest: Dict[str, List[str]] = {}
        conflict_by_dest: Dict[str, int] = {}
        old_files_to_delete: List[tuple[str, str]] = []
        newly_landed_labels: List[str] = []
        newly_eps: List[str] = []
        newly_keys: List[str] = []
        planned_ep_tags: set[str] = set()

        for vf in videos:
            if len(newly_landed_labels) >= quota:
                _bump("quota_skipped")
                break
            ext = posixpath.splitext(vf.name)[1].lower()
            file_key = f"{vf.name}:{vf.size}"
            _, new_score, _ = score_media_quality(
                vf.name,
                vf.size,
                prefer_resolution=settings.prefer_resolution,
                prefer_source=settings.prefer_source,
                prefer_chinese_sub=settings.prefer_chinese_sub,
            )

            is_upgrade = False
            old_path_to_remove = ""
            old_id_to_remove = ""

            if kind == "tv":
                parsed = parse_season_episode(vf.full_path, default_season=default_season)
                if not parsed:
                    _bump("unparsed_episode")
                    continue
                s_num, e_num = parsed
                if s_num == 0 and filter_specials:
                    _bump("special_filtered")
                    continue
                if not allow_multi_season and (s_num != default_season or contains_other_season(vf.full_path, default_season)):
                    _bump("other_season")
                    continue
                ep_tag = f"S{s_num:02d}E{e_num:02d}"
                if ep_tag in planned_ep_tags:
                    continue

                if ep_tag in landed_eps:
                    if not best_version:
                        _bump("already_landed")
                        continue
                    prev = ep_scores.get(ep_tag) or cloud_baseline.get(ep_tag) or {}
                    old_score = int(prev.get("score") or 0)
                    old_size = int(prev.get("size") or 0)
                    better = (new_score > old_score) or (
                        new_score == old_score and vf.size > 0 and old_size > 0 and (vf.size - old_size) >= threshold_bytes
                    )
                    if not better:
                        _bump("already_landed")
                        continue
                    is_upgrade = True
                    old_path_to_remove = str(prev.get("path") or "")
                    old_id_to_remove = str(prev.get("id") or "")

                dest_dir = normalize_cloud_path(posixpath.join(cloud_entry_path, f"Season {s_num:02d}"))
                new_name = format_target_filename(
                    sub["title"], sub.get("year"), ext, kind="tv", season=s_num, episode=e_num
                )
                planned_ep_tags.add(ep_tag)
                newly_eps.append(ep_tag)
                newly_landed_labels.append(f"{ep_tag}(洗版)" if is_upgrade else ep_tag)
                ep_scores[ep_tag] = {
                    "id": vf.id,
                    "score": new_score,
                    "size": vf.size,
                    "name": new_name,
                    "path": normalize_cloud_path(posixpath.join(dest_dir, new_name)),
                }
            else:
                has_existing_movie = bool(landed_keys) or ("MOVIE" in cloud_baseline)
                if has_existing_movie:
                    if not best_version:
                        _bump("already_landed")
                        continue
                    prev = ep_scores.get("MOVIE") or cloud_baseline.get("MOVIE") or {}
                    old_score = int(prev.get("score") or 0)
                    old_size = int(prev.get("size") or 0)
                    better = (new_score > old_score) or (
                        new_score == old_score and vf.size > 0 and old_size > 0 and (vf.size - old_size) >= threshold_bytes
                    )
                    if not better:
                        _bump("already_landed")
                        continue
                    is_upgrade = True
                    old_path_to_remove = str(prev.get("path") or "")
                    old_id_to_remove = str(prev.get("id") or "")

                dest_dir = cloud_entry_path
                new_name = format_target_filename(sub["title"], sub.get("year"), ext, kind="movie")
                newly_landed_labels.append(f"{new_name}(洗版)" if is_upgrade else new_name)
                ep_scores["MOVIE"] = {
                    "id": vf.id,
                    "score": new_score,
                    "size": vf.size,
                    "name": new_name,
                    "path": normalize_cloud_path(posixpath.join(dest_dir, new_name)),
                }

            if is_upgrade:
                _bump("upgraded")
                new_final_path = normalize_cloud_path(posixpath.join(dest_dir, new_name))
                if old_path_to_remove and normalize_cloud_path(old_path_to_remove) != new_final_path:
                    old_files_to_delete.append((old_path_to_remove, old_id_to_remove))
                conflict_by_dest[dest_dir] = CONFLICT_OVERWRITE
            else:
                conflict_by_dest.setdefault(dest_dir, CONFLICT_SKIP)

            newly_keys.append(file_key)
            item_ref = vf.id or vf.full_path
            parent_dir = posixpath.dirname(vf.full_path)
            if vf.name != new_name:
                renames.append((item_ref, new_name))
                moved_ref = vf.id or normalize_cloud_path(posixpath.join(parent_dir, new_name))
            else:
                moved_ref = item_ref
            moves_by_dest.setdefault(dest_dir, []).append(moved_ref)
            move_names_by_dest.setdefault(dest_dir, []).append(new_name)

            old_stem = posixpath.splitext(vf.name)[0].lower()
            new_stem = posixpath.splitext(new_name)[0]
            for sf in subtitles_by_stem.get(old_stem) or []:
                s_ext = posixpath.splitext(sf.name)[1].lower()
                s_new_name = f"{new_stem}{s_ext}"
                s_parent = posixpath.dirname(sf.full_path)
                s_ref = sf.id or sf.full_path
                if sf.name != s_new_name:
                    renames.append((s_ref, s_new_name))
                    moves_by_dest[dest_dir].append(sf.id or normalize_cloud_path(posixpath.join(s_parent, s_new_name)))
                else:
                    moves_by_dest[dest_dir].append(s_ref)
                move_names_by_dest[dest_dir].append(s_new_name)

        if not moves_by_dest:
            return []

        if renames:
            await c115.rename_files(renames)

        # Move new files FIRST (safe atomic order: never delete old before new landed!)
        for dest_dir, src_refs in moves_by_dest.items():
            await c115.ensure_folder(dest_dir)
            policy = conflict_by_dest.get(dest_dir, CONFLICT_SKIP)
            await c115.move_files(
                src_refs,
                dest_dir,
                conflict_policy=policy,
                src_names=move_names_by_dest.get(dest_dir),
            )

        # After move succeeded, safely remove replaced old files (only when best_version upgraded)
        delete_fn = getattr(c115, "delete_replaced_file", None)
        if callable(delete_fn):
            for old_p, old_fid in old_files_to_delete:
                try:
                    await delete_fn(old_p, cloud_entry_path, file_id=old_fid)
                except CookieExpiredError:
                    raise
                except Exception as exc:
                    self.log.warning("洗版清理旧文件失败（新文件已入库）%s: %s", old_p, exc)

        # Update landed state only after move succeeded
        sub["landed_episodes"] = sorted(landed_eps.union(newly_eps))
        sub["landed_files"] = sorted(landed_keys.union(newly_keys))
        sub["episode_scores"] = ep_scores
        sub["library_id"] = target_info["library_id"]
        sub["last_landed_at"] = int(time.time())

        # If best_version is ON, do not auto-complete so future polls can keep upgrading
        if not best_version:
            if kind == "movie" or sub.get("mode") == "oneshot":
                sub["status"] = "completed"
            elif sub.get("total_episodes") and len(sub["landed_episodes"]) >= int(sub["total_episodes"]):
                sub["status"] = "completed"

        # Trigger targeted MovieClaw scan (NEVER fall back to full library scan)
        try:
            scan_body = (
                {"cloud_paths": [target_info["mc_entry_path"]]}
                if target_info.get("is_cloud_folder", True)
                else {"paths": [target_info["mc_entry_path"]]}
            )
            await self.ops.call(
                "library.scan.start",
                {
                    "library_id": target_info["library_id"],
                    "body": scan_body,
                },
            )
        except Exception as exc:
            self.log.warning("定向扫描触发失败（不影响已归档文件）: %s", exc)

        return newly_landed_labels

    async def _transfer_share_link(
        self,
        c115: Client115,
        http: httpx.AsyncClient,
        sub: Dict[str, Any],
        share_url: str,
        password: str,
        target_info: Dict[str, Any],
        settings: PluginSettings,
        *,
        use_snap_precheck: bool = True,
        verify_snap_content: bool = False,
        stats: Optional[Dict[str, int]] = None,
        remaining_quota: Optional[int] = None,
    ) -> Dict[str, Any]:
        snap: Optional[ShareSnapResult] = None
        if use_snap_precheck or verify_snap_content:
            snap = await check_115_share_snap(http, share_url, password)
            if use_snap_precheck and snap.available and snap.fingerprint and snap.fingerprint == sub.get("last_share_fp"):
                return {"changed": False, "landed": [], "reason": "share_unchanged"}
            if use_snap_precheck and snap.available:
                sub["_pending_fp"] = snap.fingerprint

            # Defense 3: inspect real file/folder names inside 115 share BEFORE transferring!
            if verify_snap_content and snap.available and (snap.share_title or snap.file_names):
                snap_text = " ".join([snap.share_title, *snap.file_names[:20]]).strip()
                ok_snap, reason_snap, _ = evaluate_candidate_match(
                    snap_text,
                    sub_title=sub.get("title") or "",
                    sub_year=sub.get("year"),
                    kind=sub.get("kind") or "tv",
                    is_anime=bool(sub.get("is_anime")),
                    season=int(sub.get("season") or 1),
                    allow_multi_season=bool(sub.get("allow_multi_season")),
                    include_keywords=sub.get("include_keywords"),
                    exclude_keywords=sub.get("exclude_keywords"),
                    has_homonym_conflict=False,  # File names often omit year/anime word; only reject explicit mismatch
                )
                if not ok_snap:
                    if stats is not None:
                        stats["snap_rejected"] = stats.get("snap_rejected", 0) + 1
                        stats[reason_snap] = stats.get(reason_snap, 0) + 1
                    self.log.info("Defense 3 拦截串片分享 (%s, reason=%s): %s", sub.get("title"), reason_snap, share_url)
                    return {"changed": False, "landed": [], "reason": f"snap_{reason_snap}"}

        staging_dir = normalize_cloud_path(posixpath.join(settings.staging_root, f"{sub['id']}_{int(time.time())}"))
        validate_safe_delete_path(staging_dir, settings.staging_root)
        await c115.ensure_folder(staging_dir)

        try:
            await c115.add_shared_link(share_url, staging_dir, password)
            landed = await self._ingest_staging_files(
                c115, sub, staging_dir, target_info, settings, stats=stats, remaining_quota=remaining_quota
            )
            if sub.get("_pending_fp"):
                sub["last_share_fp"] = sub.pop("_pending_fp")
            return {"changed": True, "landed": landed}
        finally:
            sub.pop("_pending_fp", None)
            try:
                await c115.safe_delete_staging(staging_dir, settings.staging_root)
            except Exception as exc:
                self.log.warning("清理暂存目录失败 %s: %s", staging_dir, exc)

    async def _check_pending_offline(
        self,
        c115: Client115,
        sub: Dict[str, Any],
        target_info: Dict[str, Any],
        settings: PluginSettings,
        *,
        stats: Optional[Dict[str, int]] = None,
    ) -> List[str]:
        pending = sub.get("pending_offline")
        if not pending or not isinstance(pending, dict):
            return []
        staging_dir = pending.get("staging_dir") or ""
        if not staging_dir:
            sub["pending_offline"] = None
            return []

        tasks = await c115.list_offline_files(
            target_url=str(pending.get("url") or ""),
            info_hash=str(pending.get("info_hash") or ""),
        )
        finished = any(t.status == OFFLINE_FINISHED for t in tasks)
        failed = bool(tasks) and all(t.status == OFFLINE_ERROR for t in tasks)

        if failed:
            sub["pending_offline"] = None
            try:
                await c115.safe_delete_staging(staging_dir, settings.staging_root)
            except Exception:
                pass
            return []

        if not finished and tasks:
            return []

        landed = await self._ingest_staging_files(c115, sub, staging_dir, target_info, settings, stats=stats)
        if landed or finished:
            sub["pending_offline"] = None
            try:
                await c115.safe_delete_staging(staging_dir, settings.staging_root)
            except Exception as exc:
                self.log.warning("清理离线暂存目录失败 %s: %s", staging_dir, exc)
        return landed

    async def process_subscription(self, sub_id: str) -> Dict[str, Any]:
        sub = await self.get_sub(sub_id)
        if not sub:
            raise HTTPException(404, f"找不到订阅: {sub_id}")
        if sub.get("status") == "completed":
            return {"sub_id": sub_id, "status": "completed", "landed": []}

        settings = await self.get_settings()
        if not settings.cookie_115.strip():
            raise CookieExpiredError("请先在设置中扫码登录或填写 115 Cookie")

        c115 = self._make_115(settings)
        http, own_http = await self._http()
        landed_total: List[str] = []
        stats: Dict[str, int] = {}
        quota_left = int(settings.max_transfer_per_sync)
        try:
            target_info = await self.resolve_target_paths(sub, settings)
            if sub.get("auto_library", True) and target_info.get("route_reason"):
                sub["route_matched"] = target_info.get("route_matched")
                sub["route_reason"] = target_info.get("route_reason")
            sub["last_checked_at"] = int(time.time())
            sub["last_error"] = ""

            # 1. Finish any in-flight offline download first
            if sub.get("pending_offline"):
                got_off = await self._check_pending_offline(c115, sub, target_info, settings, stats=stats)
                landed_total.extend(got_off)
                quota_left = max(0, quota_left - len(got_off))

            mode = sub.get("mode", "search")

            # 2. Direct share-link watch or oneshot link
            if mode in ("share_watch", "oneshot") and sub.get("share_url") and quota_left > 0:
                url = sub["share_url"].strip()
                if url.startswith(("magnet:", "ed2k://")):
                    if not sub.get("pending_offline"):
                        staging_dir = normalize_cloud_path(
                            posixpath.join(settings.staging_root, f"{sub['id']}_off_{int(time.time())}")
                        )
                        validate_safe_delete_path(staging_dir, settings.staging_root)
                        await c115.ensure_folder(staging_dir)
                        await c115.add_offline_files(url, staging_dir)
                        sub["pending_offline"] = {
                            "url": url,
                            "info_hash": extract_magnet_hash(url),
                            "staging_dir": staging_dir,
                            "created_at": int(time.time()),
                        }
                else:
                    res = await self._transfer_share_link(
                        c115,
                        http,
                        sub,
                        url,
                        sub.get("share_password") or "",
                        target_info,
                        settings,
                        use_snap_precheck=(mode == "share_watch"),
                        verify_snap_content=False,  # User explicitly pasted/selected this link
                        stats=stats,
                        remaining_quota=quota_left,
                    )
                    landed_total.extend(res.get("landed") or [])

            # 3. Search mode (PanSou + TG public channels + 4-defense anti-mismatch!)
            elif mode == "search" and not sub.get("pending_offline") and quota_left > 0:
                raw_candidates = await self._discover_candidates(http, sub, settings)
                tried = set(sub.get("tried_urls") or [])
                scored_candidates: List[tuple[int, int, Candidate]] = []

                for cand in raw_candidates:
                    if cand.url in tried:
                        continue
                    stats["candidates_seen"] = stats.get("candidates_seen", 0) + 1
                    ok_match, reason, bonus = evaluate_candidate_match(
                        cand.title,
                        sub_title=sub.get("title") or "",
                        sub_year=sub.get("year"),
                        kind=sub.get("kind") or "tv",
                        is_anime=bool(sub.get("is_anime")),
                        season=int(sub.get("season") or 1),
                        allow_multi_season=bool(sub.get("allow_multi_season")),
                        include_keywords=sub.get("include_keywords"),
                        exclude_keywords=sub.get("exclude_keywords"),
                        has_homonym_conflict=bool(sub.get("has_homonym_conflict")),
                    )
                    if not ok_match:
                        stats[reason] = stats.get(reason, 0) + 1
                        continue
                    _, q_score, _ = score_media_quality(
                        cand.title,
                        prefer_resolution=settings.prefer_resolution,
                        prefer_source=settings.prefer_source,
                        prefer_chinese_sub=settings.prefer_chinese_sub,
                    )
                    # Prefer 115 share links over magnet/ed2k, then higher match+quality score
                    link_pri = 0 if cand.link_type == "115" else 1
                    scored_candidates.append((link_pri, -(bonus + q_score), cand))

                scored_candidates.sort(key=lambda x: (x[0], x[1]))

                for _, _, cand in scored_candidates:
                    if quota_left <= 0:
                        stats["quota_skipped"] = stats.get("quota_skipped", 0) + 1
                        break
                    tried.add(cand.url)
                    if cand.link_type == "115":
                        res = await self._transfer_share_link(
                            c115,
                            http,
                            sub,
                            cand.url,
                            cand.password,
                            target_info,
                            settings,
                            use_snap_precheck=False,
                            verify_snap_content=True,  # Defense 3!
                            stats=stats,
                            remaining_quota=quota_left,
                        )
                        got = res.get("landed") or []
                        landed_total.extend(got)
                        quota_left = max(0, quota_left - len(got))
                        if got and sub.get("kind") == "movie" and not sub.get("best_version"):
                            break
                    elif cand.link_type in ("magnet", "ed2k"):
                        staging_dir = normalize_cloud_path(
                            posixpath.join(settings.staging_root, f"{sub['id']}_off_{int(time.time())}")
                        )
                        validate_safe_delete_path(staging_dir, settings.staging_root)
                        await c115.ensure_folder(staging_dir)
                        await c115.add_offline_files(cand.url, staging_dir)
                        sub["pending_offline"] = {
                            "url": cand.url,
                            "info_hash": extract_magnet_hash(cand.url),
                            "staging_dir": staging_dir,
                            "created_at": int(time.time()),
                        }
                        break
                sub["tried_urls"] = list(tried)[-120:]

            sub["last_stats"] = stats
            await self.save_sub(sub)

            if landed_total:
                await self._notify(
                    f"{PLUGIN_ID}.landed",
                    {
                        "title": sub["title"],
                        "message": f"新入库 {len(landed_total)} 个文件（{', '.join(landed_total[:6])}）",
                    },
                )
            return {
                "sub_id": sub_id,
                "status": sub.get("status", "active"),
                "landed": landed_total,
                "stats": stats,
            }
        except CookieExpiredError as exc:
            await self._record_cookie_expired(str(exc), notify=True)
            sub["last_error"] = str(exc)
            sub["last_stats"] = stats
            sub["last_checked_at"] = int(time.time())
            await self.save_sub(sub)
            raise
        except Exception as exc:
            sub["last_error"] = str(exc)
            sub["last_stats"] = stats
            sub["last_checked_at"] = int(time.time())
            await self.save_sub(sub)
            await self._notify(f"{PLUGIN_ID}.error", {"title": sub["title"], "reason": str(exc)})
            raise
        finally:
            await c115.close()
            if own_http:
                await http.aclose()

    async def _discover_candidates(
        self, http: httpx.AsyncClient, sub: Dict[str, Any], settings: PluginSettings
    ) -> List[Candidate]:
        keywords = sub.get("keywords") or [sub["title"]]
        primary_kw = keywords[0]
        found: List[Candidate] = []

        if settings.pansou_url:
            try:
                found.extend(
                    await search_pansou(
                        http,
                        settings.pansou_url,
                        primary_kw,
                        username=settings.pansou_username,
                        password=settings.pansou_password,
                        channels=(sub.get("channels") or settings.tg_channels) or None,
                    )
                )
            except Exception as exc:
                self.log.warning("PanSou 搜索失败 (%s): %s", primary_kw, exc)

        if settings.tg_channels:
            cached = await self._load_all_tg_cache()
            if not cached:
                await self.sync_tg_channels(http=http, settings=settings)
                cached = await self._load_all_tg_cache()
            allowed_chs = {c.lower() for c in (sub.get("channels") or []) if c}
            for item in cached:
                if allowed_chs and (item.get("channel") or "").lower() not in allowed_chs:
                    continue
                if title_matches_resource(item.get("title") or "", keywords):
                    found.append(
                        Candidate(
                            link_type=item.get("link_type", "115"),
                            url=item.get("url", ""),
                            password=item.get("password", ""),
                            title=item.get("title", ""),
                            source=item.get("source", "tg"),
                            published_at=item.get("published_at", ""),
                        )
                    )
            if not any((c.source or "").startswith("tg") for c in found) and primary_kw:
                live_res = await self.list_tg_cache(
                    query=primary_kw,
                    channel="",
                    limit=20,
                    live=True,
                    channels=[c for c in settings.tg_channels if not allowed_chs or c.lower() in allowed_chs],
                )
                for item in live_res.get("items") or []:
                    found.append(
                        Candidate(
                            link_type=item.get("link_type", "115"),
                            url=item.get("url", ""),
                            password=item.get("password", ""),
                            title=item.get("title", ""),
                            source=item.get("source", "tg"),
                            published_at=item.get("published_at", ""),
                        )
                    )

        return found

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

    async def _load_all_tg_cache(self) -> List[Dict[str, Any]]:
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
            return (
                httpx.AsyncClient(
                    proxy=cfg.tg_proxy.strip(), timeout=25.0, follow_redirects=True, trust_env=False
                ),
                True,
            )
        return await self._http()

    async def sync_tg_channels(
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
                            client, ch, after_msg_id=last_id
                        )
                        return ch, existing, new_id, cands, display_name, None
                    except Exception as exc:
                        self.log.warning("同步 TG 频道失败 (%s): %s", ch, exc)
                        return ch, existing, last_id, [], "", str(exc)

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
    ) -> Dict[str, Any]:
        all_items = await self._load_all_tg_cache()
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
                                cands, _, _ = await fetch_tg_channel_with_meta(client, ch, keyword=q_raw)
                                return ch, cands, None
                            except Exception as exc:
                                self.log.warning("实时搜索 TG 频道历史失败 (%s, %s): %s", ch, q_raw, exc)
                                return ch, [], str(exc)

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

    # ------------------------------------------------------------------
    # /deliver with 3-tier Confidence Gate & Pending Inbox (Scheme A)
    # ------------------------------------------------------------------

    async def deliver_text(self, body: DeliverBody) -> Dict[str, Any]:
        """Recognize 115 share / magnet / ed2k links from free text.

        Only auto-ingests on HIGH confidence; ambiguous (including homonym anime vs live-action),
        low-confidence, or multi-work collection packs go safely to ``pending_inbox``!
        """
        cands = extract_candidates_from_text(body.text or "", source="deliver")
        if not cands:
            return {
                "recognized": False,
                "status": "unrecognized",
                "message": "未识别到 115 分享链接、磁力(magnet)或电驴(ed2k)链接",
            }
        cand = cands[0]

        parsed = parse_raw_title(body.title or body.text or "", cand.url)
        snap_names: List[str] = []
        snap_pack = False

        # Pure 115 share link with no title text -> unauthenticated share/snap title recovery
        if cand.link_type == "115" and (not parsed.clean_title or len(parsed.clean_title) < 2):
            http, own_http = await self._http()
            try:
                snap = await check_115_share_snap(http, cand.url, cand.password)
                if snap.available:
                    snap_names = snap.file_names[:10]
                    # Check if share contains multiple distinct movie years -> multi-movie pack
                    movie_years = {
                        y for fn in snap.file_names
                        for y in re.findall(r"[（(\[]\s*((?:19|20)\d{2})\s*[）)\]]", fn)
                    }
                    if len(movie_years) >= 2 and not any(parse_season_episode(fn) for fn in snap.file_names[:10]):
                        snap_pack = True
                    fallback_src = snap.share_title or (snap.file_names[0] if snap.file_names else "")
                    if fallback_src:
                        parsed = parse_raw_title(fallback_src, cand.url)
            finally:
                if own_http:
                    await http.aclose()

        explicit_kind = body.media_type if body.media_type in ("movie", "tv") else parsed.kind_hint
        query_title = (body.title or "").strip() or parsed.clean_title

        async def _enqueue_pending(reason: str, confidence: str, tmdb_candidates: List[Dict[str, Any]]) -> Dict[str, Any]:
            inbox_item = {
                "id": "inb_" + uuid.uuid4().hex[:10],
                "created_at": int(time.time()),
                "raw_text": (body.text or "")[:300],
                "guessed_title": query_title or "未命名资源",
                "guessed_year": parsed.year,
                "guessed_kind": explicit_kind or "tv",
                "guessed_season": parsed.season or body.season,
                "link_type": cand.link_type,
                "url": cand.url,
                "password": cand.password,
                "mode": body.mode if body.mode in ("oneshot", "share_watch") else "oneshot",
                "library_id": int(body.library_id) if body.library_id and str(body.library_id).isdigit() else None,
                "confidence": confidence,
                "reason": reason,
                "snap_names": snap_names[:6],
                "candidates": [
                    {
                        "tmdb_id": c.get("tmdb_id"),
                        "title": c.get("title") or c.get("name") or "",
                        "year": c.get("year"),
                        "media_type": c.get("media_type") or "tv",
                        "is_anime": bool(c.get("is_anime")),
                        "poster_url": c.get("poster_url") or "",
                    }
                    for c in tmdb_candidates[:6]
                ],
            }
            await self.add_pending_inbox(inbox_item)
            await self._notify(
                f"{PLUGIN_ID}.pending",
                {"title": inbox_item["guessed_title"], "reason": reason},
            )
            return {
                "recognized": True,
                "status": "pending_confirmation",
                "confidence": confidence,
                "reason": reason,
                "inbox_id": inbox_item["id"],
                "candidates": inbox_item["candidates"],
                "link_type": cand.link_type,
                "url": cand.url,
                "password": cand.password,
            }

        # Gate 1: Multi-work collection pack -> NEVER auto-ingest into a single movie/show!
        if parsed.is_collection_pack or snap_pack:
            return await _enqueue_pending("检测到多部合集包，为防错分库已转入待确认收件箱", "pack", [])

        # Gate 2: Empty / unidentifiable title -> Pending Inbox
        if not query_title:
            return await _enqueue_pending("未能从文本或分享快照中提取有效片名，请手动指定作品", "low", [])

        # Search TMDB via MovieClaw's real search.titles operation (FIXED from nonexistent media.search!)
        tmdb_results: List[Dict[str, Any]] = []
        try:
            tmdb_results = await self.search_tmdb_titles(query_title, kind=explicit_kind or None)
            if not tmdb_results and parsed.aliases:
                tmdb_results = await self.search_tmdb_titles(parsed.aliases[0], kind=explicit_kind or None)
        except Exception as exc:
            self.log.warning("deliver 调用 search.titles 失败 (%s): %s", query_title, exc)

        if not tmdb_results:
            return await _enqueue_pending(f"TMDB 未找到「{query_title}」的匹配作品，请人工确认", "low", [])

        # Gate 3: Evaluate confidence — require normalized exact title/alias match & no unresolved ambiguity
        want_keys = {normalize_title_key(query_title)} | {normalize_title_key(a) for a in parsed.aliases if a}
        exact_matches: List[Dict[str, Any]] = []
        for item in tmdb_results:
            item_keys = {normalize_title_key(item.get("title") or item.get("name") or "")}
            if item.get("original_title"):
                item_keys.add(normalize_title_key(item["original_title"]))
            for al in item.get("aliases") or []:
                item_keys.add(normalize_title_key(al))
            if want_keys & item_keys:
                exact_matches.append(item)

        if not exact_matches:
            return await _enqueue_pending(
                f"「{query_title}」无精确 TMDB 标题匹配（置信度不足），请从候选中点选确认",
                "low",
                tmdb_results,
            )

        # Narrow exact matches using explicit year / anime-vs-live signal / media_type
        narrowed = list(exact_matches)
        if explicit_kind in ("movie", "tv"):
            by_kind = [c for c in narrowed if c.get("media_type") == explicit_kind]
            if by_kind:
                narrowed = by_kind
        if parsed.year:
            by_year = [c for c in narrowed if c.get("year") and abs(int(c["year"]) - int(parsed.year)) <= 1]
            if by_year:
                narrowed = by_year
        if parsed.anime_signal == "anime":
            by_sig = [c for c in narrowed if c.get("is_anime")]
            if by_sig:
                narrowed = by_sig
        elif parsed.anime_signal == "live_action":
            by_sig = [c for c in narrowed if not c.get("is_anime")]
            if by_sig:
                narrowed = by_sig

        # Homonym conflict check: if multiple candidates remain (e.g. 雪中悍刀行 anime + live-action) -> Ambiguous!
        if len(narrowed) > 1:
            has_anime_mix = len({bool(c.get("is_anime")) for c in narrowed}) > 1
            reason = (
                f"「{query_title}」同时命中动漫与真人剧候选，请手动确认目标作品"
                if has_anime_mix
                else f"「{query_title}」命中 {len(narrowed)} 部同名作品，请手动确认年份与版本"
            )
            return await _enqueue_pending(reason, "ambiguous", narrowed)

        # Check year conflict on the sole winner
        winner = narrowed[0]
        if parsed.year and winner.get("year") and abs(int(winner["year"]) - int(parsed.year)) > 2:
            return await _enqueue_pending(
                f"文本年份 ({parsed.year}) 与唯一候选《{winner.get('title')}》({winner.get('year')}) 不一致，请确认",
                "ambiguous",
                tmdb_results,
            )

        # HIGH confidence! Auto-route & ingest immediately
        return await self._create_and_run_delivered_sub(
            title=str(winner.get("title") or winner.get("name") or query_title),
            kind=str(winner.get("media_type") or explicit_kind or "movie"),
            year=winner.get("year"),
            tmdb_id=winner.get("tmdb_id"),
            poster_url=str(winner.get("poster_url") or ""),
            is_anime=bool(winner.get("is_anime")),
            has_homonym_conflict=bool(winner.get("has_homonym_conflict")),
            library_id=(int(body.library_id) if body.library_id and str(body.library_id).isdigit() else None),
            season=parsed.season or body.season,
            mode=body.mode if body.mode in ("oneshot", "share_watch") else "oneshot",
            cand=cand,
            allow_multi_season=False,
        )

    async def _create_and_run_delivered_sub(
        self,
        *,
        title: str,
        kind: str,
        year: Optional[int],
        tmdb_id: Optional[int],
        poster_url: str,
        is_anime: bool,
        has_homonym_conflict: bool,
        library_id: Optional[int],
        season: int,
        mode: str,
        cand: Candidate,
        allow_multi_season: bool = False,
    ) -> Dict[str, Any]:
        settings = await self.get_settings()
        auto_lib = library_id is None
        resolved_lib_id = library_id
        route_matched: Optional[bool] = None
        route_reason = ""
        if auto_lib:
            rinfo = await self.resolve_auto_library(title, kind, year=year, tmdb_id=tmdb_id)
            resolved_lib_id = rinfo.get("library_id")
            route_matched = rinfo.get("route_matched")
            route_reason = rinfo.get("route_reason") or ""

        sub = {
            "id": "sub_" + uuid.uuid4().hex[:10],
            "title": title,
            "kind": kind,
            "year": year,
            "tmdb_id": tmdb_id,
            "poster_url": poster_url,
            "library_id": resolved_lib_id,
            "auto_library": auto_lib,
            "route_matched": route_matched,
            "route_reason": route_reason,
            "season": season,
            "total_episodes": None,
            "mode": mode,
            "share_url": cand.url,
            "share_password": cand.password,
            "keywords": [title],
            "channels": [],
            "is_anime": is_anime,
            "has_homonym_conflict": has_homonym_conflict,
            "include_keywords": [],
            "exclude_keywords": [],
            "allow_multi_season": allow_multi_season,
            "best_version": settings.default_best_version,
            "filter_specials": settings.filter_specials,
            "status": "active",
            "landed_episodes": [],
            "landed_files": [],
            "episode_scores": {},
            "tried_urls": [],
            "last_share_fp": "",
            "pending_offline": None,
            "last_error": "",
            "last_stats": {},
            "created_at": int(time.time()),
            "last_checked_at": 0,
            "last_landed_at": 0,
        }
        await self.save_sub(sub)
        run_res = await self.process_subscription(sub["id"])
        return {
            "recognized": True,
            "status": "ingested",
            "confidence": "high",
            "link_type": cand.link_type,
            "url": cand.url,
            "password": cand.password,
            "title": title,
            "media_type": kind,
            "tmdb_id": tmdb_id,
            "is_anime": is_anime,
            "library_id": sub.get("library_id"),
            "route_matched": route_matched,
            "route_reason": route_reason,
            "sub_id": sub["id"],
            "result": run_res,
        }

    async def confirm_pending_inbox(self, item_id: str, body: InboxConfirmBody) -> Dict[str, Any]:
        entry = await self.remove_pending_inbox(item_id)
        if not entry:
            raise HTTPException(404, "待确认条目不存在或已处理")
        cand = Candidate(
            link_type=entry.get("link_type", "115"),
            url=entry.get("url", ""),
            password=entry.get("password", ""),
            title=entry.get("guessed_title", ""),
            source="inbox",
        )
        return await self._create_and_run_delivered_sub(
            title=body.title.strip(),
            kind=body.kind,
            year=body.year,
            tmdb_id=body.tmdb_id,
            poster_url=body.poster_url.strip(),
            is_anime=body.is_anime,
            has_homonym_conflict=False,
            library_id=body.library_id,
            season=body.season,
            mode=body.mode,
            cand=cand,
            allow_multi_season=body.allow_multi_season,
        )

    # ------------------------------------------------------------------
    # Resource Search & Full Poll
    # ------------------------------------------------------------------

    async def search_resources(
        self, query: str, *, live: bool = False, limit: int = 40
    ) -> Dict[str, Any]:
        """Aggregate live resource search across PanSou and TG channels for UI display."""
        q = (query or "").strip()
        settings = await self.get_settings()
        if not q:
            return {
                "query": "",
                "pansou_configured": bool(settings.pansou_url),
                "pansou_error": "",
                "tg_errors": [],
                "items": [],
                "counts": {"pansou": 0, "tg": 0, "total": 0},
            }

        http, close_http = await self._http()
        pansou_items: List[Dict[str, Any]] = []
        pansou_err = ""
        try:
            if settings.pansou_url:
                try:
                    cands = await search_pansou(
                        http,
                        settings.pansou_url,
                        q,
                        username=settings.pansou_username,
                        password=settings.pansou_password,
                        channels=settings.tg_channels or None,
                    )
                    for c in cands[:limit]:
                        title_str = c.title or c.url
                        pansou_items.append(
                            {
                                "source": "pansou",
                                "channel": "",
                                "link_type": c.link_type,
                                "url": c.url,
                                "password": c.password,
                                "title": title_str,
                                "specs": extract_media_specs(title_str)[:5],
                                "published_at": c.published_at,
                                "from_live": True,
                            }
                        )
                except Exception as exc:
                    pansou_err = str(exc)
        finally:
            if close_http:
                await http.aclose()

        tg_res = await self.list_tg_cache(query=q, limit=limit, live=live)
        tg_items_raw = tg_res.get("items") or []
        if not live and not tg_items_raw and (settings.tg_channels or []):
            tg_res = await self.list_tg_cache(query=q, limit=limit, live=True)
            tg_items_raw = tg_res.get("items") or []

        tg_errors = tg_res.get("live_errors") or []
        merged: List[Dict[str, Any]] = []
        seen_urls = set()
        ps_count = 0
        tg_count = 0

        for it in pansou_items:
            u = (it.get("url") or "").strip()
            if not u or u in seen_urls:
                continue
            seen_urls.add(u)
            merged.append(it)
            ps_count += 1

        for it in tg_items_raw:
            u = (it.get("url") or "").strip()
            if not u or u in seen_urls:
                continue
            seen_urls.add(u)
            title_str = it.get("title") or u
            merged.append(
                {
                    "source": "tg",
                    "channel": it.get("channel") or "",
                    "link_type": it.get("link_type") or "115",
                    "url": u,
                    "password": it.get("password") or "",
                    "title": title_str,
                    "specs": extract_media_specs(title_str)[:5],
                    "published_at": it.get("published_at") or "",
                    "from_live": bool(it.get("from_live")),
                }
            )
            tg_count += 1

        return {
            "query": q,
            "pansou_configured": bool(settings.pansou_url),
            "pansou_error": pansou_err,
            "tg_errors": tg_errors,
            "items": merged[: max(limit, 1)],
            "counts": {"pansou": ps_count, "tg": tg_count, "total": len(merged)},
        }

    async def poll_all(self) -> Dict[str, Any]:
        if self._poll_lock.locked():
            return {"status": "busy", "checked": 0, "landed": 0, "errors": []}
        async with self._poll_lock:
            settings = await self.get_settings()
            cookie_st = await self.check_and_update_cookie_status(settings, notify_on_invalid=True)
            if not cookie_st.get("valid"):
                err_msg = cookie_st.get("error") or "115 Cookie 已失效，本轮轮询已跳过"
                summary = {
                    "at": int(time.time()),
                    "checked": 0,
                    "landed": 0,
                    "errors": [{"sub_id": "", "title": "115 Cookie", "error": err_msg}],
                    "cookie_invalid": True,
                }
                await self.store.set(KEY_LAST_POLL, summary, secret=False)
                return summary
            try:
                await self.sync_tg_channels()
            except Exception as exc:
                self.log.warning("轮询前同步 TG 缓存异常: %s", exc)
            subs = await self.list_subs()
            checked = 0
            landed_count = 0
            errors: List[Dict[str, str]] = []
            for sub in subs:
                if sub.get("status") != "active":
                    continue
                checked += 1
                try:
                    res = await self.process_subscription(sub["id"])
                    landed_count += len(res.get("landed") or [])
                except CookieExpiredError as exc:
                    errors.append({"sub_id": sub["id"], "title": sub.get("title", ""), "error": str(exc)})
                    break
                except Exception as exc:
                    errors.append({"sub_id": sub["id"], "title": sub.get("title", ""), "error": str(exc)})
            summary = {
                "at": int(time.time()),
                "checked": checked,
                "landed": landed_count,
                "errors": errors,
            }
            await self.store.set(KEY_LAST_POLL, summary, secret=False)
            return summary


# ---------------------------------------------------------------------------
# FastAPI Router Builder
# ---------------------------------------------------------------------------


def build_router(engine: SubEngine) -> APIRouter:
    router = APIRouter()

    @router.get("/state", operation_id=f"plugins.{PLUGIN_ID}.state", summary="获取订阅看板、待确认收件箱与配置摘要")
    async def get_state():
        settings = await engine.get_settings()
        subs = await engine.list_subs()
        inbox = await engine.list_pending_inbox()
        last_poll = await engine.store.get(KEY_LAST_POLL, default=None)
        cookie_status = await engine.get_cookie_status()
        ch_meta = await engine.store.get(KEY_TG_CHANNEL_META, default={}) or {}
        libs = []
        try:
            libs = await engine._list_mc_libraries()
        except Exception:
            libs = []
        return {
            "version": VERSION,
            "configured": bool(settings.cookie_115.strip()),
            "cookie_status": cookie_status,
            "tg_channels": settings.tg_channels or [],
            "tg_channel_aliases": settings.tg_channel_aliases or {},
            "tg_channel_meta": ch_meta,
            "default_best_version": settings.default_best_version,
            "filter_specials": settings.filter_specials,
            "poll_interval_minutes": settings.poll_interval_minutes,
            "subscriptions": subs,
            "pending_inbox": inbox,
            "libraries": [
                {
                    "id": lb.get("id"),
                    "name": lb.get("name"),
                    "kind": lb.get("kind"),
                    "is_default": bool(lb.get("is_default")),
                    "has_rules": bool(lb.get("match_rules")),
                }
                for lb in libs
            ],
            "last_poll": last_poll,
        }

    @router.get("/settings", operation_id=f"plugins.{PLUGIN_ID}.settings.get", summary="获取插件配置（脱敏）")
    async def get_settings():
        s = await engine.get_settings()
        data = s.model_dump()
        data["cookie_115"] = "***" if s.cookie_115 else ""
        data["pansou_password"] = "***" if s.pansou_password else ""
        data["cookie_status"] = await engine.get_cookie_status()
        return data

    @router.put("/settings", operation_id=f"plugins.{PLUGIN_ID}.settings.put", summary="保存插件配置")
    async def put_settings(body: SettingsUpdateBody):
        s = await engine.save_settings(body)
        return {"ok": True, "configured": bool(s.cookie_115.strip())}

    @router.post("/settings/test-115", operation_id=f"plugins.{PLUGIN_ID}.settings.test_115", summary="检测 115 Cookie 有效性并校验暂存目录")
    async def test_115():
        s = await engine.get_settings()
        if not s.cookie_115.strip():
            raise HTTPException(400, "请先扫码登录或填写 115 Cookie")
        try:
            res = await engine.check_and_update_cookie_status(s, notify_on_invalid=False, check_staging=True)
            return {
                "ok": bool(res.get("valid")),
                "valid": bool(res.get("valid")),
                "user_id": res.get("user_id") or "",
                "user_name": res.get("user_name") or "",
                "checked_at": res.get("checked_at") or 0,
                "error": res.get("error") or "",
                "staging_exists": bool(res.get("staging_exists")),
            }
        except Cloud115Error as exc:
            raise HTTPException(502, str(exc))

    @router.post("/settings/test-tg", operation_id=f"plugins.{PLUGIN_ID}.settings.test_tg", summary="测试 TG 公开频道连通性与延迟")
    async def test_tg():
        cfg = await engine.get_settings()
        test_ch = (cfg.tg_channels[0] if cfg.tg_channels else "telegram")
        client, own_client = await engine._tg_client(cfg)
        try:
            return await test_tg_proxy_latency(
                client, channel=test_ch, using_proxy=bool(cfg.tg_proxy and cfg.tg_proxy.strip())
            )
        except Exception as exc:
            raise HTTPException(502, str(exc))
        finally:
            if own_client:
                await client.aclose()

    @router.post("/115/qr/start", operation_id=f"plugins.{PLUGIN_ID}.qr.start", summary="获取 115 App 扫码登录二维码")
    async def qr_start(body: QrStartBody):
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True, trust_env=False) as client:
            try:
                sess = await qr_115_start(client, app=body.app)
            except Exception as exc:
                raise HTTPException(502, str(exc))
        sid = "qr_" + uuid.uuid4().hex[:10]
        if len(engine._qr_sessions) >= 10:
            engine._qr_sessions.pop(next(iter(engine._qr_sessions)))
        engine._qr_sessions[sid] = sess
        return {"session_id": sid, "app": sess["app"], "png_data_url": sess["png_data_url"]}

    @router.get("/115/qr/poll", operation_id=f"plugins.{PLUGIN_ID}.qr.poll", summary="轮询 115 扫码状态并自动保存 Cookie")
    async def qr_poll(session_id: str):
        sess = engine._qr_sessions.get(session_id)
        if not sess:
            raise HTTPException(404, "二维码会话不存在或已过期")
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True, trust_env=False) as client:
            try:
                st = await qr_115_status(client, sess["uid"], sess.get("time"), sess.get("sign"))
                if st == 2:
                    cookie_str = await qr_115_finish(client, sess["app"], sess["uid"])
                    updated_cfg = await engine.save_settings(SettingsUpdateBody(cookie_115=cookie_str))
                    cookie_st = await engine.check_and_update_cookie_status(updated_cfg, notify_on_invalid=False)
                    engine._qr_sessions.pop(session_id, None)
                    return {
                        "status": 2,
                        "state": "confirmed",
                        "message": "扫码登录成功，115 Cookie 已加密保存",
                        "cookie_status": cookie_st,
                    }
            except Exception as exc:
                raise HTTPException(502, str(exc))
        if st in (-1, -2):
            engine._qr_sessions.pop(session_id, None)
        state_map = {
            None: ("waiting", "等待扫码..."),
            0: ("waiting", "请使用 115 App 扫码..."),
            1: ("scanned", "已扫码，请在手机 115 App 点击确认登录"),
            -1: ("expired", "二维码已过期，请重新获取"),
            -2: ("cancelled", "已取消登录"),
        }
        state_key, msg = state_map.get(st, ("waiting", "等待扫码..."))
        return {"status": st if st is not None else 0, "state": state_key, "message": msg}

    @router.post("/search-title", operation_id=f"plugins.{PLUGIN_ID}.search_title", summary="搜索 TMDB 影视信息（含动漫标识与同名冲突检测）")
    async def search_title(body: SearchTitleBody):
        try:
            titles = await engine.search_tmdb_titles(body.query.strip(), kind=body.kind)
            return {"titles": titles}
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(502, str(exc))

    @router.post("/preview-route", operation_id=f"plugins.{PLUGIN_ID}.preview_route", summary="实时预演目标媒体库、路由理由与 115 落盘路径")
    async def preview_route_endpoint(body: PreviewRouteBody):
        return await engine.preview_route(body)

    @router.get("/search-resources", operation_id=f"plugins.{PLUGIN_ID}.search_resources", summary="聚合搜索 PanSou 与 TG 频道片源")
    async def search_resources_route(q: str = "", live: bool = False, limit: int = 40):
        return await engine.search_resources(q, live=live, limit=limit)

    @router.post("/subscriptions", operation_id=f"plugins.{PLUGIN_ID}.subs.create", summary="创建影视追更订阅")
    async def create_subscription(body: CreateSubBody):
        settings = await engine.get_settings()
        sub_id = "sub_" + uuid.uuid4().hex[:10]
        share_url = body.share_url.strip()
        share_pwd = body.share_password.strip()
        if share_url and not share_pwd:
            cands = extract_candidates_from_text(share_url)
            if cands:
                share_url = cands[0].url
                share_pwd = cands[0].password

        auto_lib = body.library_id is None
        resolved_lib_id = body.library_id
        route_matched: Optional[bool] = None
        route_reason = ""
        if auto_lib:
            rinfo = await engine.resolve_auto_library(
                body.title.strip(),
                body.kind,
                year=body.year,
                tmdb_id=body.tmdb_id,
            )
            resolved_lib_id = rinfo.get("library_id")
            route_matched = rinfo.get("route_matched")
            route_reason = rinfo.get("route_reason") or ""
        else:
            route_reason = "用户手动指定媒体库"

        sub = {
            "id": sub_id,
            "title": body.title.strip(),
            "kind": body.kind,
            "year": body.year,
            "tmdb_id": body.tmdb_id,
            "poster_url": body.poster_url.strip(),
            "library_id": resolved_lib_id,
            "auto_library": auto_lib,
            "route_matched": route_matched,
            "route_reason": route_reason,
            "season": body.season,
            "total_episodes": body.total_episodes,
            "mode": body.mode,
            "share_url": share_url,
            "share_password": share_pwd,
            "keywords": _clean_str_list(body.keywords) or [body.title.strip()],
            "channels": [c.strip().lstrip("@") for c in (body.channels or []) if c and c.strip()],
            "is_anime": bool(body.is_anime),
            "has_homonym_conflict": bool(body.has_homonym_conflict),
            "include_keywords": _clean_str_list(body.include_keywords),
            "exclude_keywords": _clean_str_list(body.exclude_keywords),
            "allow_multi_season": bool(body.allow_multi_season),
            "best_version": settings.default_best_version if body.best_version is None else bool(body.best_version),
            "filter_specials": settings.filter_specials if body.filter_specials is None else bool(body.filter_specials),
            "status": "active",
            "landed_episodes": [],
            "landed_files": [],
            "episode_scores": {},
            "tried_urls": [],
            "last_share_fp": "",
            "pending_offline": None,
            "last_error": "",
            "last_stats": {},
            "created_at": int(time.time()),
            "last_checked_at": 0,
            "last_landed_at": 0,
        }
        await engine.save_sub(sub)
        return sub

    @router.put("/subscriptions/{sub_id}", operation_id=f"plugins.{PLUGIN_ID}.subs.update", summary="更新订阅追更设置")
    async def update_subscription(sub_id: str, body: UpdateSubBody):
        sub = await engine.get_sub(sub_id)
        if not sub:
            raise HTTPException(404, "订阅不存在")
        fields = getattr(body, "model_fields_set", None)
        if fields is None:
            fields = getattr(body, "__fields_set__", set())

        if "library_id" in fields:
            if body.library_id is None:
                # Immediately recompute auto-routing when switching back to automatic library!
                rinfo = await engine.resolve_auto_library(
                    sub.get("title") or "",
                    sub.get("kind") or "tv",
                    year=sub.get("year"),
                    tmdb_id=sub.get("tmdb_id"),
                )
                sub["auto_library"] = True
                sub["library_id"] = rinfo.get("library_id")
                sub["route_matched"] = rinfo.get("route_matched")
                sub["route_reason"] = rinfo.get("route_reason") or ""
            else:
                sub["auto_library"] = False
                sub["library_id"] = body.library_id
                sub["route_matched"] = None
                sub["route_reason"] = "用户手动指定媒体库"
        if "season" in fields and body.season is not None:
            sub["season"] = body.season
        if "total_episodes" in fields:
            sub["total_episodes"] = body.total_episodes if (body.total_episodes and body.total_episodes > 0) else None
        if "mode" in fields and body.mode:
            if sub.get("mode") != body.mode:
                sub["last_error"] = ""
            sub["mode"] = body.mode
        if "status" in fields and body.status:
            sub["status"] = body.status
        if "share_url" in fields and body.share_url is not None:
            new_url = body.share_url.strip()
            new_pwd = (
                body.share_password.strip()
                if ("share_password" in fields and body.share_password is not None)
                else sub.get("share_password", "")
            )
            if new_url and ("share_password" not in fields or not new_pwd):
                cands = extract_candidates_from_text(new_url)
                if cands:
                    new_url = cands[0].url
                    if cands[0].password:
                        new_pwd = cands[0].password
            if new_url != sub.get("share_url", ""):
                sub["last_share_fp"] = ""
                sub["last_error"] = ""
            sub["share_url"] = new_url
            sub["share_password"] = new_pwd
        elif "share_password" in fields and body.share_password is not None:
            sub["share_password"] = body.share_password.strip()
        if "keywords" in fields and body.keywords is not None:
            sub["keywords"] = _clean_str_list(body.keywords) or [sub.get("title", "")]
        if "channels" in fields and body.channels is not None:
            sub["channels"] = _clean_str_list([c.lstrip("@") for c in body.channels])
        if "is_anime" in fields and body.is_anime is not None:
            sub["is_anime"] = bool(body.is_anime)
        if "has_homonym_conflict" in fields and body.has_homonym_conflict is not None:
            sub["has_homonym_conflict"] = bool(body.has_homonym_conflict)
        if "include_keywords" in fields and body.include_keywords is not None:
            sub["include_keywords"] = _clean_str_list(body.include_keywords)
        if "exclude_keywords" in fields and body.exclude_keywords is not None:
            sub["exclude_keywords"] = _clean_str_list(body.exclude_keywords)
        if "allow_multi_season" in fields and body.allow_multi_season is not None:
            sub["allow_multi_season"] = bool(body.allow_multi_season)
        if "best_version" in fields and body.best_version is not None:
            sub["best_version"] = bool(body.best_version)
        if "filter_specials" in fields and body.filter_specials is not None:
            sub["filter_specials"] = bool(body.filter_specials)
        if body.clear_error:
            sub["last_error"] = ""

        await engine.save_sub(sub)
        return sub

    @router.delete("/subscriptions/{sub_id}", operation_id=f"plugins.{PLUGIN_ID}.subs.delete", summary="删除订阅")
    async def delete_subscription(sub_id: str):
        ok = await engine.delete_sub(sub_id)
        if not ok:
            raise HTTPException(404, "订阅不存在")
        return {"deleted": True}

    @router.post("/subscriptions/{sub_id}/check", operation_id=f"plugins.{PLUGIN_ID}.subs.check", summary="立即检查单条订阅")
    async def check_subscription(sub_id: str):
        try:
            return await engine.process_subscription(sub_id)
        except Cloud115Error as exc:
            raise HTTPException(502, str(exc))

    @router.post(
        "/deliver",
        operation_id=f"plugins.{PLUGIN_ID}.deliver",
        summary="识别文本中的 115 分享/磁力/ed2k 链接并按置信度安全入库或转入待确认收件箱",
    )
    async def deliver_link(body: DeliverBody):
        try:
            return await engine.deliver_text(body)
        except Cloud115Error as exc:
            raise HTTPException(502, str(exc))

    @router.get("/inbox", operation_id=f"plugins.{PLUGIN_ID}.inbox.list", summary="获取待人工确认的投递收件箱")
    async def list_inbox():
        items = await engine.list_pending_inbox()
        return {"items": items, "total": len(items)}

    @router.post("/inbox/{item_id}/confirm", operation_id=f"plugins.{PLUGIN_ID}.inbox.confirm", summary="确认待确认收件箱条目并立即入库")
    async def confirm_inbox(item_id: str, body: InboxConfirmBody):
        try:
            return await engine.confirm_pending_inbox(item_id, body)
        except Cloud115Error as exc:
            raise HTTPException(502, str(exc))

    @router.delete("/inbox/{item_id}", operation_id=f"plugins.{PLUGIN_ID}.inbox.delete", summary="忽略并删除待确认条目")
    async def delete_inbox(item_id: str):
        removed = await engine.remove_pending_inbox(item_id)
        if not removed:
            raise HTTPException(404, "待确认条目不存在")
        return {"deleted": True}

    @router.post("/poll", operation_id=f"plugins.{PLUGIN_ID}.poll", summary="立即执行全量追更轮询")
    async def trigger_poll():
        return await engine.poll_all()

    @router.get("/tg/items", operation_id=f"plugins.{PLUGIN_ID}.tg.items", summary="查看本地缓存并可选实时搜索 TG 频道历史")
    async def get_tg_items(q: str = "", channel: str = "", limit: int = 100, live: bool = False):
        return await engine.list_tg_cache(query=q, channel=channel, limit=limit, live=live)

    @router.post("/tg/sync", operation_id=f"plugins.{PLUGIN_ID}.tg.sync", summary="立即增量同步 TG 公开频道到本地缓存")
    async def trigger_tg_sync():
        return await engine.sync_tg_channels()

    @router.get("/tg/image", operation_id=f"plugins.{PLUGIN_ID}.tg.image", summary="代理加载 TG 频道封面图")
    async def proxy_tg_image(url: str):
        parsed = urlparse((url or "").strip())
        host = (parsed.hostname or "").lower()
        allowed_hosts = (".telesco.pe", ".telegram.org", ".cdn-telegram.org")
        if parsed.scheme != "https" or not any(host.endswith(suf) for suf in allowed_hosts):
            raise HTTPException(400, "仅允许代理 TG 官方图片域名")
        cfg = await engine.get_settings()
        client, own_client = await engine._tg_client(cfg)
        try:
            resp = await client.get(
                url.strip(),
                headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"},
                timeout=15.0,
                follow_redirects=True,
            )
            if resp.status_code != 200 or len(resp.content) > 8 * 1024 * 1024:
                raise HTTPException(502, f"图片获取失败 ({resp.status_code})")
            ctype = resp.headers.get("content-type", "image/jpeg").split(";")[0].strip()
            if not ctype.startswith("image/"):
                ctype = "image/jpeg"
            return Response(
                content=resp.content,
                media_type=ctype,
                headers={"Cache-Control": "public, max-age=86400"},
            )
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(502, f"图片代理异常: {exc}")
        finally:
            if own_client:
                await client.aclose()

    return router


# ---------------------------------------------------------------------------
# MovieClaw SDK Plugin Registration
# ---------------------------------------------------------------------------

try:
    from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_ROUTES
    from movieclaw_scheduler import SCHEDULED_TASKS, TaskDefinition, TriggerType
    from movieclaw_sdk import Context, net, plugin
    from movieclaw_sdk.events import PLUGIN_EVENTS, plugin_event
    from movieclaw_sdk.ops import HOST_OPS
except ImportError:  # Local unit-test environment without MovieClaw host
    plugin = None  # type: ignore[assignment]


class LandedEvent(BaseModel):
    model_config = ConfigDict(frozen=True)
    title: str
    message: str


class ErrorEvent(BaseModel):
    model_config = ConfigDict(frozen=True)
    title: str
    reason: str


class PendingEvent(BaseModel):
    model_config = ConfigDict(frozen=True)
    title: str
    reason: str


if plugin is not None:
    EVENT_LANDED = plugin_event(f"{PLUGIN_ID}.landed", LandedEvent, title="115 订阅新片已入库")
    EVENT_ERROR = plugin_event(f"{PLUGIN_ID}.error", ErrorEvent, title="115 订阅处理异常")
    EVENT_PENDING = plugin_event(f"{PLUGIN_ID}.pending", PendingEvent, title="115 投递待人工确认")

    @plugin(
        PLUGIN_ID,
        title="115 云盘追更订阅",
        inject=(PLUGIN_DATA, HOST_OPS, PLUGIN_ROUTES, PLUGIN_EVENTS),
        permissions=(
            "search.titles",
            "discover.get-title-details",
            "subscriptions.preview-download-routing",
            "dl.resolve-target",
            "library.list",
            "library.scan.start",
        ),
    )
    async def apply(ctx: Context) -> None:
        store = ctx.use(PLUGIN_DATA).scoped(ctx)
        ops = await ctx.use(HOST_OPS).client(ctx)
        routes = ctx.use(PLUGIN_ROUTES)
        publisher = None
        try:
            publisher = await ctx.use(PLUGIN_EVENTS).register(ctx, EVENT_LANDED, EVENT_ERROR, EVENT_PENDING)
        except ValueError as exc:
            if "已经登记过" not in str(exc):
                raise

        transport = net.http_transport(PLUGIN_ID)
        http_client = httpx.AsyncClient(transport=transport, timeout=25.0)
        ctx.effect(http_client.aclose)

        async def _emit(name: str, payload: Dict[str, Any]) -> None:
            if publisher is None:
                return
            if name == f"{PLUGIN_ID}.landed":
                await publisher.publish(EVENT_LANDED, LandedEvent(**payload))
            elif name == f"{PLUGIN_ID}.error":
                await publisher.publish(EVENT_ERROR, ErrorEvent(**payload))
            elif name == f"{PLUGIN_ID}.pending":
                await publisher.publish(EVENT_PENDING, PendingEvent(**payload))

        engine = SubEngine(
            store,
            ops,
            http_client=http_client,
            emit_event=_emit,
            log=ctx.logger,
        )

        async def scheduled_poll() -> None:
            stat = await engine.poll_all()
            ctx.logger.info(
                "115 追更轮询完成：检查 %s 部，新入库 %s 个文件，异常 %s",
                stat.get("checked", 0),
                stat.get("landed", 0),
                len(stat.get("errors") or ()),
            )

        ctx.contribute(
            SCHEDULED_TASKS,
            "poll",
            TaskDefinition(
                key=f"{ctx.entry_id}.poll",
                title="115 云盘追更轮询",
                handler=scheduled_poll,
                default_trigger_type=TriggerType.INTERVAL,
                default_interval_seconds=1800,
            ),
        )

        routes.mount(ctx, build_router(engine))
        ctx.logger.info("%s v%s 已就绪（纯 115 Cookie + MovieClaw 原生分库模式）", PLUGIN_ID, VERSION)
