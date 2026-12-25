"""Configuration, request schemas and storage keys."""
import json
import logging
import re
import unicodedata
from itertools import combinations
from cd2_client import normalize_cd2_path
from typing import Annotated, Literal, Any, Dict, List, Optional
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator, AfterValidator
from providers import NAMES


PLUGIN_ID = "yunpan-sub"
VERSION = PLUGIN_VERSION = "0.25.10"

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
KEY_MC_BRIDGE = "mc_bridge_v1"
KEY_MC_BRIDGE_SHARES = "mc_bridge_shares_v1"
KEY_MC_DEAD_SHARES = "mc_dead_shares_v1"
KEY_RE0_CHECKIN = "re0_checkin_v1"
KEY_AUTO_TIDY_CONFIG = "auto_tidy_cfg_v1"
KEY_AUTO_TIDY_LOG = "auto_tidy_log_v1"
KEY_AUTO_TIDY_SHA1 = "auto_tidy_sha1_v1"
KEY_ENHANCEMENTS = "enhancements_v1"

TG_TITLE_TTL_SECONDS = 7 * 86400
SNAPSHOT_COOLDOWN_SECONDS = 8 * 3600
RE0_MAX_RESOLVES_PER_CHECK = 3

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


ProviderName = Literal["pansou", "tg", "re0", "nullbr"]
UnlockMode = Literal["free_only", "manual_confirm", "auto_unlock_with_budget"]
MCBridgeScope = Literal["all", "kind", "selected"]
MCBridgeMinRes = Literal["", "720p", "1080p", "2160p"]
MCBridgeUpgradeTarget = Literal["1080p", "2160p"]


CleanupMode = Literal["keep_isolated", "clean_empty_only", "permanent_after_verify"]


def tidy_path(value: str) -> str:
    if (not value.startswith("/") or value != normalize_cd2_path(value) or value == "/"
            or any(ord(c) < 32 for c in value) or any(p != p.strip() for p in value.split("/"))):
        raise ValueError("请填写规范的 CD2 绝对路径")
    return value


def paths_overlap(a: str, b: str) -> bool:
    left, right = (unicodedata.normalize("NFC", p).casefold().rstrip("/") + "/" for p in (a, b))
    return left.startswith(right) or right.startswith(left)


TidyPath = Annotated[str, Field(max_length=1024), AfterValidator(tidy_path)]
TidyTerm = Annotated[str, Field(min_length=1, max_length=100)]


class TidyCategoryRule(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: TidyTerm
    media_type: Literal["any", "movie", "tv"] = "any"
    genres: List[TidyTerm] = Field(default_factory=list, max_length=30)
    countries: List[TidyTerm] = Field(default_factory=list, max_length=30)
    keywords: List[TidyTerm] = Field(default_factory=list, max_length=30)
    target_dir: TidyPath


class ManualTidyArchiveBody(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    source_path: str = Field(min_length=1)
    tmdb_id: int = Field(ge=1)
    media_type: Literal["movie", "tv"]
    title: str = Field(min_length=1, max_length=300)
    year: Optional[int] = Field(default=None, ge=1888, le=2100)
    season: Optional[int] = Field(default=None, ge=1, le=99)
    episode: Optional[int] = Field(default=None, ge=1, le=9999)
    library_id: Optional[int] = Field(default=None, ge=1)


class AutoTidyConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = False
    source_dir: Literal[""] | TidyPath = ""
    existing_dir: Literal[""] | TidyPath = ""
    redundant_dir: Literal[""] | TidyPath = ""
    interval_minutes: int = Field(30, ge=5, le=1440)
    max_items_per_run: int = Field(20, ge=1, le=100)
    min_video_mb: int = Field(50, ge=0, le=102400)
    dedup_sha1: bool = True
    dedup_library: bool = True
    use_mc_routing: bool = True
    category_rules: List[TidyCategoryRule] = Field(default_factory=list, max_length=50)
    send_failed_to_inbox: bool = False
    cleanup_empty_dirs: bool = False

    @model_validator(mode="after")
    def validate_folders(self):
        folders = [self.source_dir, self.existing_dir, self.redundant_dir]
        if not self.enabled and not any(folders) and not self.category_rules:
            return self
        if not all(folders) or any(paths_overlap(a, b) for a, b in combinations(folders, 2)):
            raise ValueError("三个目录必须独立且不能嵌套")
        if any(paths_overlap(rule.target_dir, folder) for rule in self.category_rules for folder in folders):
            raise ValueError("分类目录不能与整理目录重叠")
        return self


class PluginSettings(BaseModel):
    staging_cleanup_mode: CleanupMode = "keep_isolated"
    enabled_providers: List[ProviderName] = ["pansou", "tg"]
    provider_order: List[ProviderName] = list(NAMES)
    provider_min_interval: float = Field(3, ge=0, le=60)
    pansou_src: str = ""
    pansou_plugins: List[str] = []
    pansou_channels: List[str] = []
    re0_auth_mode: Literal["oauth", "mp", "proxy"] = "oauth"
    re0_profile: str = ""
    re0_base_url: str = "https://re0.me/api/open"
    re0_client_id: str = ""
    re0_proxy_base: str = "https://hdhive.symedia.top"
    re0_proxy_secret: str = Field("", repr=False)
    re0_unlock_mode: UnlockMode = "free_only"
    re0_max_points_per_unlock: int = Field(10, ge=0)
    re0_daily_points_budget: int = Field(50, ge=0)
    re0_auto_checkin: bool = Field(default=True, description="是否开启影巢每日自动签到（仅支持已授权的代理/OpenAPI，每天最多执行 1 次）")
    re0_checkin_hour: int = Field(default=8, ge=0, le=23, description="每日自动签到最早触发小时（北京时间 0-23）")
    nullbr_base_url: str = "https://api.nullbr.com"
    nullbr_app_id: str = ""
    nullbr_max_pages: int = Field(5, ge=1, le=30)
    cd2_endpoint: str = Field(default="http://127.0.0.1:19798", description="CloudDrive2 地址")
    cd2_token: str = Field(default="", description="CloudDrive2 Bearer API Token")
    reuse_strm_cookie: bool = False
    cookie_115: str = Field(default="", description="115 Cookie（可选，用于 /115open 转存和自动整理指纹补全，加密保存）")
    staging_root: str = Field(default="/115/_mc_staging", description="CD2 暂存目录（必须与目标库同 115 挂载）")
    cd2_root_map: str = Field(
        default="",
        description="MovieClaw 网盘路径到 CD2 路径前缀映射，每行一条：MovieClaw 前缀=CD2 前缀",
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
    mc_bridge_enabled: bool = Field(default=False, description="是否启用 MovieClaw 订阅智能分流（网盘优先、PT 兜底、超时切回网盘）")
    mc_bridge_scope: MCBridgeScope = Field(default="all", description="接管范围：all=全部，kind=按类型，selected=指定订阅")
    mc_bridge_kinds: List[Literal["movie", "tv"]] = Field(default_factory=lambda: ["movie", "tv"], description="按类型接管时启用的媒体类型")
    mc_bridge_selected_ids: List[int] = Field(default_factory=list, description="指定接管的 MovieClaw 订阅 ID 列表")
    mc_bridge_excluded_ids: List[int] = Field(default_factory=list, description="手动豁免的 MovieClaw 订阅 ID 列表")
    mc_bridge_pt_reclaim_minutes: int = Field(default=120, ge=5, le=10080, description="PT 兜底超时（分钟）：超时仍未下载到且网盘有源时切回网盘")
    mc_bridge_batch_limit: int = Field(default=8, ge=1, le=50, description="每轮自动轮询最多评估的 MC 订阅数量")
    mc_bridge_auto_pause_pt: bool = Field(default=True, description="网盘检测与转存期间短暂暂停 PT 投递，完成后自动恢复")
    mc_bridge_min_resolution: MCBridgeMinRes = Field(default="", description="网盘优先最低分辨率门槛（留空不限，可选 720p / 1080p / 2160p）")
    mc_bridge_require_chinese_sub: bool = Field(default=False, description="是否要求网盘资源含中字或国语配音（排除无中字/生肉）")
    mc_bridge_reject_cam: bool = Field(default=True, description="是否拦截枪版/TC/TS/CAM/抢先版，避免低质网盘截胡 PT 高码")
    mc_bridge_first_check_allow_paid: bool = Field(default=False, description="首次查网盘无免费源时直接按单次积分上限解锁影巢 115 源（免费源始终优先，需影巢设为预算内自动）")
    mc_bridge_reclaim_allow_paid: bool = Field(default=False, description="阶梯兜底：平时严格免费，仅 PT 超时/卡死切回网盘时允许按低积分上限解锁（需影巢设为预算内自动）")
    mc_bridge_reclaim_max_points: int = Field(default=2, ge=0, le=50, description="阶梯兜底单条积分上限（不超过影巢全局单次上限）")
    mc_bridge_notify: bool = Field(default=True, description="MC 智能分流网盘秒存或超时切回网盘成功时推送 MovieClaw 原生精简战报通知（脱敏不含片名）")
    mc_bridge_upgrade_enabled: bool = Field(default=False, description="网盘先看后洗：曾走网盘秒存的订阅若后续出现更高画质免费 115 源，在云端原子替换删旧")
    mc_bridge_upgrade_target: MCBridgeUpgradeTarget = Field(default="2160p", description="网盘洗版目标清晰度（达标后自动停止洗版）")


class OAuthStart(BaseModel):
    callback: str
    return_path: str = "/"


class ResourceSlug(BaseModel):
    slug: str = Field(pattern="^[a-zA-Z0-9_-]{1,128}$")


class PendingClear(ResourceSlug):
    confirmed_not_charged: Literal[True]


class UnlockBody(ResourceSlug):
    points: int = Field(gt=0)
    confirm: Literal[True]


class SettingsUpdateBody(BaseModel):
    staging_cleanup_mode: Optional[CleanupMode] = None
    enabled_providers: Optional[List[ProviderName]] = None
    provider_order: Optional[List[ProviderName]] = None
    provider_min_interval: Optional[float] = None
    pansou_src: Optional[str] = None
    pansou_plugins: Optional[List[str]] = None
    pansou_channels: Optional[List[str]] = None
    re0_base_url: Optional[str] = None
    re0_client_id: Optional[str] = None
    re0_proxy_base: Optional[str] = None
    re0_proxy_secret: Optional[str] = Field(None, repr=False)
    re0_app_secret: Optional[str] = Field(None, repr=False)
    re0_access_token: Optional[str] = Field(None, repr=False)
    re0_refresh_token: Optional[str] = Field(None, repr=False)
    re0_unlock_mode: Optional[UnlockMode] = None
    re0_max_points_per_unlock: Optional[int] = None
    re0_daily_points_budget: Optional[int] = None
    re0_auto_checkin: Optional[bool] = None
    re0_checkin_hour: Optional[int] = Field(default=None, ge=0, le=23)
    nullbr_base_url: Optional[str] = None
    nullbr_app_id: Optional[str] = None
    nullbr_api_key: Optional[str] = Field(None, repr=False)
    nullbr_max_pages: Optional[int] = None
    cd2_endpoint: Optional[str] = None
    cd2_token: Optional[str] = Field(None, repr=False)
    reuse_strm_cookie: Optional[bool] = None
    cookie_115: Optional[str] = Field(None, repr=False)
    staging_root: Optional[str] = None
    cd2_root_map: Optional[str] = None
    pansou_url: Optional[str] = None
    pansou_username: Optional[str] = None
    pansou_password: Optional[str] = Field(None, repr=False)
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
    mc_bridge_enabled: Optional[bool] = None
    mc_bridge_scope: Optional[MCBridgeScope] = None
    mc_bridge_kinds: Optional[List[Literal["movie", "tv"]]] = None
    mc_bridge_selected_ids: Optional[List[int]] = None
    mc_bridge_excluded_ids: Optional[List[int]] = None
    mc_bridge_pt_reclaim_minutes: Optional[int] = Field(default=None, ge=5, le=10080)
    mc_bridge_batch_limit: Optional[int] = Field(default=None, ge=1, le=50)
    mc_bridge_auto_pause_pt: Optional[bool] = None
    mc_bridge_min_resolution: Optional[MCBridgeMinRes] = None
    mc_bridge_require_chinese_sub: Optional[bool] = None
    mc_bridge_reject_cam: Optional[bool] = None
    mc_bridge_first_check_allow_paid: Optional[bool] = None
    mc_bridge_reclaim_allow_paid: Optional[bool] = None
    mc_bridge_reclaim_max_points: Optional[int] = Field(default=None, ge=0, le=50)
    mc_bridge_notify: Optional[bool] = None
    mc_bridge_upgrade_enabled: Optional[bool] = None
    mc_bridge_upgrade_target: Optional[MCBridgeUpgradeTarget] = None


class MCBridgeSyncBody(BaseModel):
    dry_run: bool = False
    limit: Optional[int] = Field(default=None, ge=1, le=50)


class MCBridgeActionBody(BaseModel):
    action: Literal["check_cloud", "dry_run", "fallback_pt", "include", "exclude", "check_upgrade"]


class MCBridgeBatchBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["check_cloud", "dry_run", "fallback_pt", "include", "exclude", "check_upgrade"]
    ids: List[Annotated[int, Field(ge=1)]] = Field(min_length=1, max_length=50)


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
    target_episodes: Optional[List[Annotated[int, Field(ge=1, le=9999)]]] = Field(None, max_length=1000)
    providers: Optional[List[ProviderName]] = None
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
    target_episodes: Optional[List[Annotated[int, Field(ge=1, le=9999)]]] = Field(None, max_length=1000)
    providers: Optional[List[ProviderName]] = None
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
    expected_best_version: Optional[bool] = None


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


class EpisodeAction(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    season: Optional[int] = Field(None, ge=1, le=99)
    target_episodes: List[Annotated[int, Field(ge=1, le=9999)]] = Field(min_length=1, max_length=1)


class BatchBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: Literal["pause", "resume", "check"]
    ids: List[Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]] = Field(min_length=1, max_length=30)


class EnhancementToggleBody(BaseModel):
    enabled: bool


class PublicError(HTTPException):
    """Only locally authored messages and sanitized diagnostics may reach the UI."""


def check_size(value):
    if len(json.dumps(value, ensure_ascii=False).encode('utf-8')) > 63000:
        raise PublicError(413, '单条插件数据过大，请缩减内容后重试')


class BoundedStore:
    """One guard for all PLUGIN_DATA writes, including provider and channel keys."""
    def __init__(self, store):
        self._store = store

    def __getattr__(self, name):
        return getattr(self._store, name)

    async def set(self, key, value, *, secret):
        check_size(value)
        return await self._store.set(key, value, secret=secret)
