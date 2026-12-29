"""MetaTube 影音刮削核心流水线。

职责：
- 媒体库绑定、三态模式识别与健康诊断（local / cloud_hidden_sidecar / cloud_no_root）
- 清单增量同步与失联保护（空列表/接口异常熔断 + missing_streak >= 3）
- 番号清洗解析（标准有码/FC2/无码/分卷/标签/黑名单）
- 本地旧 NFO 复用（MDCx/JavSP）与 asyncio.Semaphore 可配置并发刮削（1-8，默认 3）：
  Aeterna 为主（本地并发 -> 联网单槽串行补全），MetaTube 字段合并兜底
- 图片缓存（MetaTube 图代理 + 白名单防 SSRF + Pillow 2:3 裁切）
- 旁车写出（本地同目录 / .movieclaw-cloud 隐藏目录）与 MovieClaw 原生 `library.items.refresh-metadata`
- 单条重匹配 / 手动指定番号 / 候选选定 / 失败重试 / 字段锁定 / 差距检查
"""

from __future__ import annotations

import asyncio
import logging
import time
from copy import deepcopy
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlparse

import httpx
from pydantic import BaseModel, Field

from .gfriends import DEFAULT_GFRIENDS_BASE_URL, GfriendsClient, normalize_base_url
from .aeterna import (
    DEFAULT_AETERNA_BASE_URL,
    DEFAULT_AETERNA_PAGE_SIZE,
    AeternaClient,
    AeternaError,
    filter_sort_torrents,
    merge_work_fields,
    missing_key_fields,
    normalize_aeterna_movie,
)
from .mappings import (
    DEFAULT_ACTOR_MAPPING_URL,
    DEFAULT_GENRE_MAPPING_URL,
    MappingClient,
    clean_genres,
    normalize_mapping_lang,
)
from .images import (
    DEFAULT_IMAGE_WHITELIST,
    PrivateImageCache,
    actor_avatar_key,
    crop_avatar_jpeg,
    crop_mode_to_metatube_pos,
    crop_poster_jpeg,
    download_image_bytes,
    normalize_fanart_jpeg,
)
from .mc_adapter import (
    LibraryDiagnosis,
    MovieClawAdapter,
    diagnose_library,
    is_unwritable_root_cloud_path,
    sidecar_paths_for,
)
from .metatube import MetaTubeClient, MetaTubeError, normalize_metatube_movie
from .nfo import parse_nfo, render_nfo
from .parser import extract_code, normalize_manual_code, safe_work_id
from .storage import SplitKeyStorage

PLUGIN_ID = "mc-metatube-library"
VERSION = "0.3.0"
JOB_TYPE_SYNC = f"{PLUGIN_ID}:sync"
OVERVIEW_TTL_SECONDS = 60.0
MISSING_STREAK_THRESHOLD = 3
COOLDOWN_SECONDS_NOT_FOUND = 6 * 3600
COOLDOWN_SECONDS_ERROR = 900
ACTOR_MISS_COOLDOWN_SECONDS = 7 * 86400
DIAGNOSIS_SAMPLE_LIMIT = 3
ITEM_FLUSH_BATCH_SIZE = 10

DEFAULT_ACTOR_ALIASES: Dict[str, str] = {
    "鬼頭桃菜": "三上悠亚",
    "三上悠亜": "三上悠亚",
    "橋本ありな": "新有菜",
    "新ありな": "新有菜",
    "深田えいみ": "深田咏美",
    "河北彩花": "河北彩伽",
}


class PluginSettings(BaseModel):
    # 旧版本 settings_v1 残留字段直接忽略，不报错
    model_config = {"extra": "ignore"}
    metatube_url: str = Field(default="", description="MetaTube Server 地址，如 http://127.0.0.1:8080")
    metatube_token: str = Field(default="", description="MetaTube Bearer Token（加密保存）")
    concurrency: int = Field(default=3, ge=1, le=8, description="并发刮削数（1~8，默认 3）")
    timeout_seconds: float = Field(default=15.0, ge=3.0, le=120.0, description="单次请求超时（秒）")
    max_retries: int = Field(default=2, ge=0, le=5, description="失败退避重试次数")
    jitter_ms: int = Field(default=120, ge=0, le=3000, description="请求随机抖动（毫秒）")
    proxy: str = Field(default="", description="可选代理地址，如 http://127.0.0.1:7890")
    use_metatube_image_proxy: bool = Field(default=True, description="优先使用 MetaTube 图片代理接口（支持水印与裁切参数）")
    image_crop_mode: str = Field(default="right", description="默认海报 2:3 裁切区：right / center / left / none")
    image_crop_ratio: float = Field(default=0.6667, ge=0.4, le=1.5, description="MetaTube 主图宽高比（默认 2:3）")
    image_badge: str = Field(default="", description="MetaTube 图片水印参数（留空不加，如 zimu / uncensored）")
    image_whitelist: List[str] = Field(
        default_factory=lambda: list(DEFAULT_IMAGE_WHITELIST),
        description="允许直接拉取图片的域名白名单（防 SSRF）",
    )
    default_blur_cover: bool = Field(default=True, description="私密海报墙默认开启封面模糊遮罩")
    fallback_search: bool = Field(default=True, description="MetaTube 搜索开启 fallback 兜底")
    gfriends_enabled: bool = Field(default=True, description="启用 Gfriends 演员头像索引主源")
    gfriends_base_url: str = Field(
        default=DEFAULT_GFRIENDS_BASE_URL,
        description="Gfriends Filetree.json 与头像仓库镜像基地址",
    )
    aeterna_base_url: str = Field(
        default=DEFAULT_AETERNA_BASE_URL,
        description="Aeterna 后端地址（NAS 内用局域网 IP，禁用 127.0.0.1）",
    )
    aeterna_api_key: str = Field(default="", description="Aeterna API Key（X-API-Key，加密保存）")
    aeterna_page_size: int = Field(default=DEFAULT_AETERNA_PAGE_SIZE, ge=1, le=200, description="Aeterna 资源搜索每页条数（插件内分页）")
    metatube_avatar_fallback: bool = Field(
        default=False,
        description="Gfriends 未命中时允许回退 MetaTube 检索演员头像（默认关闭以提速）",
    )
    mapping_lang: str = Field(
        default="zh_cn",
        description="远程映射表目标语言：zh_cn / zh_tw / jp",
    )
    mapping_apply_nfo: bool = Field(
        default=True,
        description="写入 NFO 时同步归一女优名与清洗标签",
    )
    actor_mapping_enabled: bool = Field(
        default=True,
        description="启用远程女优别名映射表",
    )
    actor_mapping_url: str = Field(
        default=DEFAULT_ACTOR_MAPPING_URL,
        description="远程女优别名映射表地址（支持 XML / JSON）",
    )
    genre_mapping_enabled: bool = Field(
        default=True,
        description="启用远程标签清洗表",
    )
    genre_mapping_url: str = Field(
        default=DEFAULT_GENRE_MAPPING_URL,
        description="远程标签清洗表地址（mapping_info.xml）",
    )


class LibraryBindingConfig(BaseModel):
    mc_library_id: int
    name: str = ""
    reuse_local_nfo: bool = True
    write_nfo: bool = True
    write_artwork: bool = True
    skip_scraped: bool = True
    auto_scan_enabled: bool = True
    scan_interval_min: int = Field(default=60, ge=10, le=1440)
    blur_cover: bool = True
    last_sync_at: Optional[int] = None
    last_sync_summary: Dict[str, Any] = Field(default_factory=dict)


def _code_matches_exact(norm_code: str, candidate: Dict[str, Any]) -> bool:
    target = (norm_code or "").upper().replace("-", "").replace("_", "")
    if not target:
        return False
    for field in ("number", "id"):
        val = str(candidate.get(field) or "").upper().replace("-", "").replace("_", "")
        if val and val == target:
            return True
    return False


def _merge_work_with_locks(
    existing: Optional[Dict[str, Any]],
    incoming: Dict[str, Any],
    *,
    meta_source: str,
    crop_mode: str,
) -> Dict[str, Any]:
    now = int(time.time())
    if not existing:
        out = dict(incoming)
        out["meta_source"] = meta_source
        out["locked_fields"] = []
        out["crop_mode"] = crop_mode
        out["image_version"] = 1
        out["revision"] = 1
        out["updated_at"] = now
        return out

    locked = set(existing.get("locked_fields") or [])
    out = dict(existing)
    merge_fields = (
        "code",
        "provider",
        "provider_id",
        "homepage",
        "title",
        "orig_title",
        "sort_title",
        "plot",
        "release_date",
        "year",
        "runtime_min",
        "rating",
        "studio",
        "maker",
        "label",
        "director",
        "series",
        "genres",
        "actors",
        "cover_url",
        "thumb_url",
        "poster_url",
        "fanart_url",
        "preview_images",
    )
    for k in merge_fields:
        if k in locked:
            continue
        val = incoming.get(k)
        if val is not None and val != "" and val != []:
            out[k] = val
    out["meta_source"] = meta_source
    out["locked_fields"] = sorted(locked)
    out.setdefault("crop_mode", crop_mode)
    out["revision"] = int(existing.get("revision") or 1) + 1
    out["updated_at"] = now
    return out


class MetaTubeEngine:
    """核心业务引擎（同时服务 FastAPI 路由、plugin-jobs 后台任务与定时任务）。"""

    def __init__(
        self,
        storage: SplitKeyStorage,
        adapter: MovieClawAdapter,
        *,
        image_cache: Optional[PrivateImageCache] = None,
        http_client: Optional[httpx.AsyncClient] = None,
        jobs_client: Any = None,
        log: Optional[logging.Logger] = None,
    ) -> None:
        self.storage = storage
        self.adapter = adapter
        self.image_cache = image_cache or PrivateImageCache(adapter.files)
        self._wall_snapshot: Optional[Dict[str, Any]] = None
        self._wall_lock = asyncio.Lock()
        self._state_lock = asyncio.Lock()
        self._loading_patches: Optional[List[Callable[[Dict[str, Any]], None]]] = None
        self._settings_cache: Optional[PluginSettings] = None
        self._mc_libs_cache: Optional[List[Dict[str, Any]]] = None
        self._mc_libs_expires: float = 0.0
        self._prewarm_task: Optional[asyncio.Task[Any]] = None
        self._mapping_refresh_task: Optional[asyncio.Task[Any]] = None
        self.storage.on_wall_patch = self._on_storage_patch
        self.image_cache.on_image_saved = self._patch_image_in_cache
        self.image_cache.on_avatar_saved = self._patch_avatar_in_cache
        self.gfriends = GfriendsClient(adapter.files, storage, http_client=http_client)
        self.mappings = MappingClient(adapter.files, storage, http_client=http_client)
        self._http_client = http_client
        self._proxy_http_client: Optional[httpx.AsyncClient] = None
        self._proxy_http_key: str = ""
        self._lazy_avatar_sem = asyncio.Semaphore(8)
        self._avatar_inflight: Dict[str, asyncio.Future[Optional[bytes]]] = {}
        self.jobs_client = jobs_client
        self.log = log or logging.getLogger(PLUGIN_ID)
        self._code_locks: Dict[str, asyncio.Lock] = {}
        self._actor_locks: Dict[str, asyncio.Lock] = {}
        self._sync_locks: Dict[int, asyncio.Lock] = {}
        self._debounce_tasks: Dict[int, asyncio.Task[Any]] = {}
        self._debounce_counts: Dict[int, int] = {}
        self._avatar_sync_task: Optional[asyncio.Task[Any]] = None
        self._avatar_sync_status: Dict[str, Any] = self._blank_avatar_sync_status()
        # Aeterna 联网刮削单槽串行锁 + 资源封面懒加载内存缓存（code -> (bytes, media_type, ts)）
        self._aeterna_online_lock = asyncio.Lock()
        self._aeterna_poster_cache: Dict[str, Tuple[bytes, str, float]] = {}

    @staticmethod
    def _blank_avatar_sync_status() -> Dict[str, Any]:
        return {
            "running": False,
            "phase": "idle",
            "current": 0,
            "total": 0,
            "total_actors": 0,
            "fetched": 0,
            "already_cached": 0,
            "missed": 0,
            "nfo_current": 0,
            "nfo_total": 0,
            "nfo_rewritten": 0,
            "works_updated": 0,
            "by_source": {"gfriends": 0, "metatube": 0, "thumb": 0},
            "gfriends_status": "",
            "error": "",
            "started_at": 0,
            "finished_at": 0,
        }

    def get_avatar_sync_status(self) -> Dict[str, Any]:
        st = dict(self._avatar_sync_status)
        st["by_source"] = dict(st.get("by_source") or {"gfriends": 0, "metatube": 0, "thumb": 0})
        return st

    async def close(self) -> None:
        """插件停用或重载时取消所有尚未触发的事件防抖任务与后台头像补拉任务。"""
        tasks: List[asyncio.Task[Any]] = list(self._debounce_tasks.values())
        self._debounce_tasks.clear()
        self._debounce_counts.clear()
        if self._avatar_sync_task is not None and not self._avatar_sync_task.done():
            tasks.append(self._avatar_sync_task)
        self._avatar_sync_task = None
        if self._prewarm_task is not None and not self._prewarm_task.done():
            tasks.append(self._prewarm_task)
        self._prewarm_task = None
        if self._mapping_refresh_task is not None and not self._mapping_refresh_task.done():
            tasks.append(self._mapping_refresh_task)
        self._mapping_refresh_task = None
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._proxy_http_client is not None:
            client_to_close = self._proxy_http_client
            self._proxy_http_client = None
            self._proxy_http_key = ""
            try:
                await client_to_close.aclose()
            except Exception:
                pass

    def _get_http_client(self, proxy: str = "", timeout: float = 20.0) -> Optional[httpx.AsyncClient]:
        """复用全局连接池；配置代理时按代理地址缓存长驻连接池，避免逐请求重建握手。"""
        clean_proxy = str(proxy or "").strip()
        if not clean_proxy:
            return self._http_client
        if self._proxy_http_client is not None and self._proxy_http_key == clean_proxy:
            return self._proxy_http_client
        old = self._proxy_http_client
        common_kw: Dict[str, Any] = {
            "timeout": max(10.0, float(timeout or 20.0)),
            "follow_redirects": True,
            "limits": httpx.Limits(max_connections=32, max_keepalive_connections=16),
        }
        try:
            self._proxy_http_client = httpx.AsyncClient(proxy=clean_proxy, **common_kw)
        except TypeError:
            self._proxy_http_client = httpx.AsyncClient(proxies=clean_proxy, **common_kw)
        self._proxy_http_key = clean_proxy
        if old is not None:
            try:
                asyncio.get_running_loop().create_task(old.aclose())
            except RuntimeError:
                pass
        return self._proxy_http_client

    def _code_lock(self, code: str) -> asyncio.Lock:
        key = (code or "").upper()
        lock = self._code_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._code_locks[key] = lock
        return lock

    def _actor_lock(self, actor_key: str) -> asyncio.Lock:
        lock = self._actor_locks.get(actor_key)
        if lock is None:
            lock = asyncio.Lock()
            self._actor_locks[actor_key] = lock
        return lock

    def _lib_lock(self, mc_library_id: int) -> asyncio.Lock:
        lock = self._sync_locks.get(mc_library_id)
        if lock is None:
            lock = asyncio.Lock()
            self._sync_locks[mc_library_id] = lock
        return lock

    # ---- Aeterna（刮削主源 + 资源搜索磁力展示） ----
    def _make_aeterna_client(self, cfg: PluginSettings) -> AeternaClient:
        # Aeterna 固定直连自建客户端（trust_env=False），不复用宿主 transport、不走全局代理
        return AeternaClient(
            cfg.aeterna_base_url,
            api_key=cfg.aeterna_api_key,
            timeout=max(cfg.timeout_seconds, 30.0),
            max_retries=max(0, min(int(cfg.max_retries), 2)),
        )

    def _aeterna_configured(self, cfg: PluginSettings) -> bool:
        return bool(str(cfg.aeterna_base_url or "").strip() and str(cfg.aeterna_api_key or "").strip())

    async def _aeterna_cfg(self, override: Optional[Dict[str, Any]] = None) -> PluginSettings:
        cfg = await self.get_settings()
        if override:
            data = cfg.model_dump()
            for k, v in override.items():
                if v is not None and not (k == "aeterna_api_key" and str(v).strip() == "***"):
                    data[k] = v
            cfg = PluginSettings(**data)
        return cfg

    async def search_aeterna(
        self,
        *,
        keyword: str = "",
        site: str = "",
        only_chinese: bool = False,
        only_uc: bool = False,
        only_uhd: bool = False,
        only_free: bool = False,
        sort: str = "seeders",
        page: int = 1,
        page_size: Optional[int] = None,
    ) -> Dict[str, Any]:
        cfg = await self.get_settings()
        client = self._make_aeterna_client(cfg)
        try:
            all_items = await client.search_torrents(keyword)
        finally:
            await client.aclose()
        sites = sorted({str(it.get("site") or "") for it in all_items if it.get("site")})
        filtered = filter_sort_torrents(
            all_items,
            site=site,
            only_chinese=only_chinese,
            only_uc=only_uc,
            only_uhd=only_uhd,
            only_free=only_free,
            sort=sort,
        )
        size = max(1, min(int(page_size or cfg.aeterna_page_size or DEFAULT_AETERNA_PAGE_SIZE), 200))
        page_no = max(1, int(page or 1))
        total = len(filtered)
        start_idx = (page_no - 1) * size
        items = filtered[start_idx : start_idx + size]
        return {
            "items": items,
            "total": total,
            "page": page_no,
            "page_size": size,
            "has_more": page_no * size < total,
            "sites": sites,
        }

    async def test_aeterna_connection(self, override: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        cfg = await self._aeterna_cfg(override)
        client = self._make_aeterna_client(cfg)
        try:
            return await client.test_connection()
        finally:
            await client.aclose()

    async def fetch_aeterna_image(self, src: str) -> Tuple[bytes, str]:
        cfg = await self.get_settings()
        client = self._make_aeterna_client(cfg)
        try:
            return await client.fetch_image(src)
        finally:
            await client.aclose()

    async def fetch_aeterna_poster(self, code: str) -> Tuple[bytes, str]:
        """资源搜索封面懒加载：按番号本地刮削取 poster，内存缓存 1 小时，失败抛 AeternaError 供前端占位降级。"""
        norm = str(code or "").strip().upper()
        if not norm:
            raise AeternaError("缺少番号", status_code=400, error_kind="invalid")
        now = time.monotonic()
        cached = self._aeterna_poster_cache.get(norm)
        if cached and now - cached[2] < 3600:
            return cached[0], cached[1]
        cfg = await self.get_settings()
        client = self._make_aeterna_client(cfg)
        try:
            raw = await client.scrape(norm, online=False)
            if not raw:
                raise AeternaError("Aeterna 未找到该番号封面", status_code=404, error_kind="not_found")
            work = normalize_aeterna_movie(raw, fallback_code=norm)
            poster_url = str(work.get("poster_url") or work.get("thumb_url") or "")
            if not poster_url:
                raise AeternaError("Aeterna 该番号无海报", status_code=404, error_kind="not_found")
            content, media_type = await client.fetch_image(poster_url)
        finally:
            await client.aclose()
        if len(self._aeterna_poster_cache) >= 200:
            self._aeterna_poster_cache.clear()
        self._aeterna_poster_cache[norm] = (content, media_type, now)
        return content, media_type

    # ---- Settings & Aliases ----
    async def get_settings(self) -> PluginSettings:
        raw = await self.storage.get_settings_raw()
        try:
            return PluginSettings(**raw)
        except Exception:
            return PluginSettings()

    def masked_settings(self, cfg: PluginSettings) -> Dict[str, Any]:
        data = cfg.model_dump()
        data["has_token"] = bool(cfg.metatube_token)
        data["metatube_token"] = "***" if cfg.metatube_token else ""
        data["has_aeterna_key"] = bool(cfg.aeterna_api_key)
        data["aeterna_api_key"] = "***" if cfg.aeterna_api_key else ""
        if cfg.proxy and "@" in cfg.proxy:
            data["proxy_masked"] = True
        else:
            data["proxy_masked"] = False
        return data

    async def update_settings(self, patch: Dict[str, Any]) -> PluginSettings:
        current = await self.get_settings()
        merged = current.model_dump()
        for k, v in patch.items():
            if v is None:
                continue
            if k in ("metatube_token", "aeterna_api_key") and str(v).strip() == "***":
                continue
            merged[k] = v
        merged["mapping_lang"] = normalize_mapping_lang(str(merged.get("mapping_lang") or "zh_cn"))
        updated = PluginSettings(**merged)
        mapping_changed = any(
            getattr(current, f) != getattr(updated, f)
            for f in (
                "mapping_lang",
                "actor_mapping_enabled",
                "actor_mapping_url",
                "genre_mapping_enabled",
                "genre_mapping_url",
                "gfriends_enabled",
                "gfriends_base_url",
                "metatube_avatar_fallback",
            )
        )
        await self.storage.save_settings_raw(updated.model_dump())
        if mapping_changed:
            # 映射表设置变更后刷新内存墙快照以立即生效
            self._wall_snapshot = None
        await self.storage.append_log("info", "已更新 MetaTube 插件全局设置")
        return updated

    async def get_actor_aliases(self) -> Dict[str, str]:
        """返回用户手动覆盖的女优别名（供设置页编辑，保持轻量）。"""
        return await self.storage.get_actor_aliases()

    async def _get_remote_actor_aliases(
        self, cfg: PluginSettings, *, allow_network: bool = True
    ) -> Dict[str, str]:
        if not cfg.actor_mapping_enabled or not cfg.actor_mapping_url:
            return {}
        return await self.mappings.get_actor_aliases(
            cfg.actor_mapping_url,
            cfg.mapping_lang,
            proxy=cfg.proxy,
            timeout=max(15.0, float(cfg.timeout_seconds)),
            allow_network=allow_network,
            http_client=self._get_http_client(cfg.proxy, cfg.timeout_seconds),
        )

    async def _get_gfriends_index(
        self,
        cfg: PluginSettings,
        *,
        allow_network: bool = True,
        force_refresh: bool = False,
    ) -> Any:
        if not cfg.gfriends_enabled or not cfg.gfriends_base_url:
            return None
        return await self.gfriends.get_index(
            cfg.gfriends_base_url,
            proxy=cfg.proxy,
            timeout=cfg.timeout_seconds,
            force_refresh=force_refresh,
            allow_network=allow_network,
            http_client=self._get_http_client(cfg.proxy, cfg.timeout_seconds),
        )

    async def get_effective_actor_aliases(
        self, cfg: Optional[PluginSettings] = None, *, allow_network: bool = True
    ) -> Dict[str, str]:
        """合并生效的女优别名表：内置兜底 < 远程映射表 < 用户手动覆盖。"""
        settings = cfg or await self.get_settings()
        manual, remote = await asyncio.gather(
            self.storage.get_actor_aliases(),
            self._get_remote_actor_aliases(settings, allow_network=allow_network),
        )
        merged = dict(DEFAULT_ACTOR_ALIASES)
        merged.update(remote)
        merged.update(manual)
        return merged

    async def get_effective_genre_mapping(
        self, cfg: Optional[PluginSettings] = None, *, allow_network: bool = True
    ) -> Dict[str, str]:
        settings = cfg or await self.get_settings()
        if not settings.genre_mapping_enabled or not settings.genre_mapping_url:
            return {}
        return await self.mappings.get_genre_mapping(
            settings.genre_mapping_url,
            settings.mapping_lang,
            proxy=settings.proxy,
            timeout=max(15.0, float(settings.timeout_seconds)),
            allow_network=allow_network,
            http_client=self._get_http_client(settings.proxy, settings.timeout_seconds),
        )

    def _prepare_work_for_nfo(
        self,
        work: Dict[str, Any],
        cfg: PluginSettings,
        aliases: Dict[str, str],
        genre_mapping: Dict[str, str],
    ) -> Dict[str, Any]:
        if not cfg.mapping_apply_nfo:
            return work
        locked = set(work.get("locked_fields") or [])
        out = dict(work)
        if "actors" not in locked and aliases:
            norm_actors: List[Dict[str, Any]] = []
            seen: set[str] = set()
            for a in work.get("actors") or []:
                raw_name = a.get("name") if isinstance(a, dict) else str(a)
                cname = self._canonical_actor(raw_name, aliases)
                if not cname or cname in seen:
                    continue
                seen.add(cname)
                if isinstance(a, dict):
                    item = dict(a)
                    item["name"] = cname
                    norm_actors.append(item)
                else:
                    norm_actors.append({"name": cname})
            out["actors"] = norm_actors
        if "genres" not in locked and genre_mapping:
            out["genres"] = clean_genres(work.get("genres") or [], genre_mapping)
        return out

    async def save_actor_aliases(self, aliases: Dict[str, str]) -> Dict[str, Any]:
        shards = await self.storage.save_actor_aliases(aliases)
        saved = await self.storage.get_actor_aliases()
        await self.storage.append_log("info", f"已保存女优别名表（共 {len(saved)} 条，{shards} 个分片）")
        return {"count": len(saved), "shards": shards, "aliases": saved}

    def _canonical_actor(self, name: str, aliases: Dict[str, str]) -> str:
        n = (name or "").strip()
        return aliases.get(n, n)

    def _make_mt_client(self, cfg: PluginSettings) -> Tuple[MetaTubeClient, bool]:
        # 统一复用全局/代理长驻连接池
        use_ext = self._get_http_client(cfg.proxy, cfg.timeout_seconds)
        client = MetaTubeClient(
            cfg.metatube_url,
            token=cfg.metatube_token,
            timeout=cfg.timeout_seconds,
            concurrency=cfg.concurrency,
            jitter_ms=cfg.jitter_ms,
            max_retries=cfg.max_retries,
            proxy=cfg.proxy,
            http_client=use_ext,
        )
        return client, (use_ext is None)

    async def test_metatube(self, override: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        cfg = await self.get_settings()
        if override:
            data = cfg.model_dump()
            for k, v in override.items():
                if v is not None and not (k == "metatube_token" and str(v).strip() == "***"):
                    data[k] = v
            cfg = PluginSettings(**data)
        client, owned = self._make_mt_client(cfg)
        try:
            return await client.test_connection()
        finally:
            if owned:
                await client.aclose()

    # ---- Libraries & Diagnosis ----
    async def list_libraries_with_diagnosis(
        self,
        *,
        mc_libs: Optional[List[Dict[str, Any]]] = None,
        bound_cfgs: Optional[Dict[int, Dict[str, Any]]] = None,
        items_by_lib: Optional[Dict[int, Dict[int, Dict[str, Any]]]] = None,
    ) -> List[Dict[str, Any]]:
        if mc_libs is None or bound_cfgs is None:
            snapshot = self._wall_snapshot
            reuse_cfgs = bound_cfgs is None and snapshot is not None
            fetched_libs, fetched_cfgs = await asyncio.gather(
                self.adapter.list_video_libraries() if mc_libs is None else asyncio.sleep(0, result=mc_libs),
                asyncio.sleep(0, result=snapshot["bound_cfgs"])
                if reuse_cfgs
                else (self.storage.list_library_configs() if bound_cfgs is None else asyncio.sleep(0, result=bound_cfgs)),
            )
            if mc_libs is None:
                self._mc_libs_cache = list(fetched_libs)
                self._mc_libs_expires = time.monotonic() + OVERVIEW_TTL_SECONDS
            mc_libs = fetched_libs
            bound_cfgs = fetched_cfgs
            if items_by_lib is None and snapshot is not None:
                items_by_lib = snapshot["items_by_lib"]

        bound_live_ids = [
            int(lib.get("id") or 0)
            for lib in mc_libs
            if int(lib.get("id") or 0) in bound_cfgs
        ]
        if items_by_lib is None:
            items_by_lib = await self.storage.list_items_multi(bound_live_ids)

        result: List[Dict[str, Any]] = []
        for lib in mc_libs:
            lid = int(lib.get("id") or 0)
            items = items_by_lib.get(lid, {}) if lid in bound_cfgs else {}
            sample_paths = [str(it.get("file_path") or "") for it in items.values() if it.get("file_path")]
            diag = diagnose_library(lib, sample_file_paths=sample_paths)
            cfg = bound_cfgs.get(lid)
            mc_total = int((lib.get("stats") or {}).get("item_count") or 0)
            stats = self._summarize_items(items, library_total=mc_total)
            result.append(
                {
                    "mc_library_id": lid,
                    "name": diag.name,
                    "bound": cfg is not None,
                    "config": cfg or LibraryBindingConfig(mc_library_id=lid, name=diag.name).model_dump(),
                    "diagnosis": diag.to_dict(),
                    "stats": stats,
                }
            )
        return result

    def _summarize_items(self, items: Dict[int, Dict[str, Any]], *, library_total: int = 0) -> Dict[str, int]:
        tracked = len(items)
        lib_total = max(0, int(library_total or 0))
        counts = {
            "total": max(lib_total, tracked),
            "library_total": lib_total,
            "tracked": tracked,
            "ready": 0,
            "needs_manual": 0,
            "ambiguous": 0,
            "failed": 0,
            "ignored": 0,
            "missing": 0,
            "sidecar_written": 0,
        }
        for it in items.values():
            st = str(it.get("status") or "pending")
            if st in counts:
                counts[st] += 1
            if it.get("sidecar_written"):
                counts["sidecar_written"] += 1
        return counts

    async def bind_library(self, body: Dict[str, Any]) -> Dict[str, Any]:
        lid = int(body["mc_library_id"])
        mc_lib = await self.adapter.get_library(lid)
        if not mc_lib or str(mc_lib.get("kind") or "") != "video":
            raise ValueError(f"媒体库 #{lid} 不存在或不是 kind='video' 媒体库")
        existing = await self.storage.get_library_config(lid) or {}
        merged = LibraryBindingConfig(
            mc_library_id=lid,
            name=str(mc_lib.get("name") or f"Library #{lid}"),
        ).model_dump()
        merged.update(existing)
        for k in (
            "reuse_local_nfo",
            "write_nfo",
            "write_artwork",
            "skip_scraped",
            "auto_scan_enabled",
            "scan_interval_min",
            "blur_cover",
        ):
            if k in body and body[k] is not None:
                merged[k] = body[k]
        merged["name"] = str(mc_lib.get("name") or merged["name"])
        cfg = LibraryBindingConfig(**merged).model_dump()
        await self.storage.save_library_config(lid, cfg)
        diag = diagnose_library(mc_lib)
        action_label = "已更新媒体库配置" if existing else "已绑定 video 媒体库"
        await self.storage.append_log("info", f"{action_label}「{diag.name}」({diag.source_mode})", library_id=lid)
        return {"config": cfg, "diagnosis": diag.to_dict()}

    async def unbind_library(self, mc_library_id: int) -> Dict[str, Any]:
        deleted = await self.storage.delete_library_config(mc_library_id)
        await self.storage.append_log("info", f"已取消绑定媒体库 #{mc_library_id}", library_id=mc_library_id)
        return {"deleted": deleted, "mc_library_id": mc_library_id}

    async def sync_all_bound_libraries(
        self,
        *,
        force: bool = False,
        only_retry_failed: bool = False,
        async_job: bool = True,
    ) -> Dict[str, Any]:
        bound_cfgs = await self.storage.list_library_configs()
        lids = sorted(bound_cfgs.keys())
        triggered: List[Dict[str, Any]] = []
        errors: List[Dict[str, Any]] = []
        for lid in lids:
            try:
                if async_job:
                    res = await self.enqueue_sync_job(
                        lid, force=force, only_retry_failed=only_retry_failed
                    )
                else:
                    res = {
                        "queued": False,
                        "result": await self.sync_and_scrape_library(
                            lid, force=force, only_retry_failed=only_retry_failed
                        ),
                    }
                triggered.append({"mc_library_id": lid, **res})
            except Exception as exc:
                errors.append({"mc_library_id": lid, "error": str(exc)})
        return {"total_libraries": len(lids), "triggered": triggered, "errors": errors}

    # ---- Image Fetch & Cache ----
    async def _fetch_and_cache_images(
        self,
        work_id: str,
        work: Dict[str, Any],
        cfg: PluginSettings,
        mt_client: Optional[MetaTubeClient],
        *,
        local_poster_bytes: Optional[bytes] = None,
        local_fanart_bytes: Optional[bytes] = None,
        crop_mode_override: Optional[str] = None,
        bump_version: bool = False,
    ) -> Tuple[Optional[bytes], Optional[bytes], int]:
        safe_id = safe_work_id(work_id)
        crop_mode = crop_mode_override or str(work.get("crop_mode") or cfg.image_crop_mode or "right")
        version = int(work.get("image_version") or 1)
        if bump_version:
            version += 1

        provider = str(work.get("provider") or "")
        provider_id = str(work.get("provider_id") or "")
        cover_url = str(work.get("cover_url") or "")
        thumb_url = str(work.get("thumb_url") or cover_url)

        fanart_bytes: Optional[bytes] = None
        poster_bytes: Optional[bytes] = None

        # 1. 本地已有图片优先复用（仅非强制切裁切且存在本地图时）
        if local_fanart_bytes:
            fanart_bytes = normalize_fanart_jpeg(local_fanart_bytes)
        if local_poster_bytes:
            poster_bytes = crop_poster_jpeg(local_poster_bytes, crop_mode="none")

        # 2a. Aeterna 图片代理直下（poster/fanart URL 同源放行，复用 Pillow 裁切）
        if provider == "aeterna" and self._aeterna_configured(cfg):
            ae_client = self._make_aeterna_client(cfg)
            try:
                if fanart_bytes is None:
                    fanart_src = str(work.get("fanart_url") or cover_url or "")
                    if fanart_src:
                        try:
                            raw_bg, _mt = await ae_client.fetch_image(fanart_src)
                            fanart_bytes = normalize_fanart_jpeg(raw_bg)
                        except AeternaError:
                            pass
                if poster_bytes is None:
                    poster_src = str(work.get("poster_url") or thumb_url or "")
                    if poster_src:
                        try:
                            raw_poster, _mt = await ae_client.fetch_image(poster_src)
                            poster_bytes = crop_poster_jpeg(raw_poster, crop_mode=crop_mode)
                        except AeternaError:
                            pass
            finally:
                await ae_client.aclose()

        # 2. MetaTube 服务端代理拉图（支持裁切与水印参数）
        if (
            provider != "aeterna"
            and mt_client is not None
            and cfg.use_metatube_image_proxy
            and provider
            and provider_id
        ):
            if fanart_bytes is None:
                raw_bg = await mt_client.fetch_backdrop_image(provider, provider_id, url=cover_url)
                if raw_bg:
                    fanart_bytes = normalize_fanart_jpeg(raw_bg)
            if poster_bytes is None and crop_mode_override is None:
                pos = crop_mode_to_metatube_pos(crop_mode)
                raw_primary = await mt_client.fetch_primary_image(
                    provider,
                    provider_id,
                    url=thumb_url,
                    ratio=cfg.image_crop_ratio,
                    pos=pos,
                    badge=cfg.image_badge,
                )
                if raw_primary:
                    poster_bytes = crop_poster_jpeg(raw_primary, crop_mode="none")

        # 3. 兜底：经白名单校验直接下载封面，再用 Pillow 2:3 裁切
        if fanart_bytes is None and cover_url:
            raw_cover = await download_image_bytes(
                cover_url,
                whitelist=cfg.image_whitelist,
                metatube_base_url=cfg.metatube_url,
                allowed_base_urls=(cfg.aeterna_base_url,),
                token=cfg.metatube_token,
                proxy=cfg.proxy,
                timeout=cfg.timeout_seconds,
                http_client=self._get_http_client(cfg.proxy, cfg.timeout_seconds),
            )
            if raw_cover:
                fanart_bytes = normalize_fanart_jpeg(raw_cover)

        if poster_bytes is None:
            source_for_crop = fanart_bytes
            if source_for_crop is None and thumb_url and thumb_url != cover_url:
                source_for_crop = await download_image_bytes(
                    thumb_url,
                    whitelist=cfg.image_whitelist,
                    metatube_base_url=cfg.metatube_url,
                    allowed_base_urls=(cfg.aeterna_base_url,),
                    token=cfg.metatube_token,
                    proxy=cfg.proxy,
                    timeout=cfg.timeout_seconds,
                    http_client=self._get_http_client(cfg.proxy, cfg.timeout_seconds),
                )
            if source_for_crop:
                poster_bytes = crop_poster_jpeg(source_for_crop, crop_mode=crop_mode)

        if poster_bytes:
            await self.image_cache.save(safe_id, "poster", version, poster_bytes)
        if fanart_bytes:
            await self.image_cache.save(safe_id, "fanart", version, fanart_bytes)

        return poster_bytes, fanart_bytes, version

    # ---- Actor Avatar Fetch & Cache (Dual-Source: Gfriends Filetree + MetaTube, 100% PLUGIN_FILES IPC) ----
    def _effective_image_whitelist(self, settings: PluginSettings) -> List[str]:
        wl = list(settings.image_whitelist or DEFAULT_IMAGE_WHITELIST)
        for extra in ("cdn.jsdelivr.net", "raw.githubusercontent.com"):
            if extra not in wl:
                wl.append(extra)
        if settings.gfriends_base_url:
            host = (urlparse(settings.gfriends_base_url).hostname or "").strip().lower()
            if host and host not in wl:
                wl.append(host)
        return wl

    async def ensure_actor_avatar(
        self,
        canonical_name: str,
        *,
        raw_name: str = "",
        alias_names: Sequence[str] = (),
        known_thumb_url: str = "",
        cfg: Optional[PluginSettings] = None,
        mt_client: Optional[MetaTubeClient] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        """双源演员头像引擎：
        0) 影片自带 actor.thumb
        A) 主力极速源：Gfriends Filetree.json 内存索引（jsDelivr CDN / GitHub Raw / 自定义镜像）
        B) 互补源：MetaTube Server /v1/actors/search + /v1/images/primary
        返回 {"ok": bool, "thumb_url": str, "source": str}，未找到按 7 天冷却去重。
        """
        cname = (canonical_name or "").strip()
        if not cname:
            return {"ok": False, "thumb_url": "", "source": "invalid"}
        akey = actor_avatar_key(cname)
        async with self._actor_lock(akey):
            existing_meta = await self.storage.get_actor_meta(akey) or {}
            cached_thumb = str(existing_meta.get("thumb_url") or known_thumb_url or "").strip()
            if not force and await self.image_cache.avatar_exists(akey):
                return {"ok": True, "thumb_url": cached_thumb, "source": str(existing_meta.get("source") or "cache")}
            # 兼容旧别名（如切换中文标准名前的日文名缓存），避免重复外网下载
            if not force:
                for alt in (raw_name, *alias_names):
                    alt_name = str(alt or "").strip()
                    if not alt_name:
                        continue
                    alt_key = actor_avatar_key(alt_name)
                    if alt_key and alt_key != akey:
                        legacy_bytes = await self.image_cache.read_avatar(alt_key)
                        if legacy_bytes:
                            await self.image_cache.save_avatar(akey, legacy_bytes)
                            return {"ok": True, "thumb_url": cached_thumb, "source": "cache"}
            now = int(time.time())
            if not force:
                if existing_meta.get("status") == "miss" and int(existing_meta.get("next_retry_at") or 0) > now:
                    return {"ok": False, "thumb_url": cached_thumb, "source": "cooldown"}

            settings = cfg or await self.get_settings()
            whitelist = self._effective_image_whitelist(settings)
            shared_http = self._get_http_client(settings.proxy, settings.timeout_seconds)
            owned_mt = False
            client = mt_client
            if client is None and settings.metatube_avatar_fallback and settings.metatube_url:
                client, owned_mt = self._make_mt_client(settings)

            raw_bytes: Optional[bytes] = None
            resolved_url: str = known_thumb_url.strip()
            source: str = "miss"
            try:
                # 源 0：优先复用电影详情中已返回的 actor.thumb
                if resolved_url:
                    raw_bytes = await download_image_bytes(
                        resolved_url,
                        whitelist=whitelist,
                        metatube_base_url=settings.metatube_url,
                        allowed_base_urls=(settings.aeterna_base_url,),
                        token=settings.metatube_token,
                        proxy=settings.proxy,
                        timeout=settings.timeout_seconds,
                        http_client=shared_http,
                    )
                    if raw_bytes:
                        source = "thumb"

                # 源 A（主力极速源）：Gfriends Filetree.json 索引（支持别名表与 AI-Fix 优先）
                if raw_bytes is None and settings.gfriends_enabled and settings.gfriends_base_url:
                    gf_idx = await self._get_gfriends_index(settings, allow_network=True)
                    if gf_idx is not None:
                        cand_names: List[str] = []
                        for n in (raw_name, cname, *alias_names):
                            s = str(n or "").strip()
                            if s and s not in cand_names:
                                cand_names.append(s)
                        gf_url = gf_idx.lookup(cand_names)
                        if gf_url:
                            gf_bytes = await download_image_bytes(
                                gf_url,
                                whitelist=whitelist,
                                metatube_base_url=settings.metatube_url,
                                token=settings.metatube_token,
                                proxy=settings.proxy,
                                timeout=settings.timeout_seconds,
                                http_client=shared_http,
                            )
                            if gf_bytes:
                                raw_bytes = gf_bytes
                                resolved_url = gf_url
                                source = "gfriends"

                # 源 B（可选互补源，默认关闭）：MetaTube Server /v1/actors/search
                if raw_bytes is None and settings.metatube_avatar_fallback and client is not None and settings.metatube_url:
                    search_names: List[str] = []
                    for cand in (raw_name, cname, *alias_names):
                        s = str(cand or "").strip()
                        if s and s not in search_names:
                            search_names.append(s)

                    info: Dict[str, str] = {}
                    for qname in search_names[:2]:
                        info = await client.fetch_actor_avatar_url(qname, fallback=settings.fallback_search)
                        if info.get("url") or (info.get("provider") and info.get("id")):
                            break

                    a_url = info.get("url") or ""
                    a_prov = info.get("provider") or ""
                    a_id = info.get("id") or ""

                    if settings.use_metatube_image_proxy and a_prov and a_id:
                        raw_bytes = await client.fetch_actor_primary_image(a_prov, a_id, url=a_url)

                    if raw_bytes is None and a_url:
                        raw_bytes = await download_image_bytes(
                            a_url,
                            whitelist=whitelist,
                            metatube_base_url=settings.metatube_url,
                            token=settings.metatube_token,
                            proxy=settings.proxy,
                            timeout=settings.timeout_seconds,
                            http_client=shared_http,
                        )

                    if raw_bytes is None and not settings.use_metatube_image_proxy and a_prov and a_id:
                        raw_bytes = await client.fetch_actor_primary_image(a_prov, a_id, url=a_url)

                    if raw_bytes:
                        if a_url:
                            resolved_url = a_url
                        source = "metatube"
            finally:
                if owned_mt and client is not None:
                    await client.aclose()

            if raw_bytes:
                cropped = crop_avatar_jpeg(raw_bytes, size=240)
                if cropped:
                    await self.image_cache.save_avatar(akey, cropped)
                    await self.storage.save_actor_meta(
                        akey,
                        {
                            "name": cname,
                            "status": "ok",
                            "thumb_url": resolved_url,
                            "source": source,
                            "updated_at": now,
                            "next_retry_at": 0,
                        },
                    )
                    return {"ok": True, "thumb_url": resolved_url, "source": source}

            await self.storage.save_actor_meta(
                akey,
                {
                    "name": cname,
                    "status": "miss",
                    "thumb_url": resolved_url,
                    "source": "miss",
                    "updated_at": now,
                    "next_retry_at": now + ACTOR_MISS_COOLDOWN_SECONDS,
                },
            )
            return {"ok": False, "thumb_url": resolved_url, "source": "miss"}

    def _reverse_aliases_map(self, aliases: Dict[str, str]) -> Dict[str, List[str]]:
        rev: Dict[str, List[str]] = {}
        for alias, canon in (aliases or {}).items():
            a = str(alias or "").strip()
            c = str(canon or "").strip()
            if a and c:
                rev.setdefault(c, []).append(a)
        return rev

    def _build_avatar_lookup_table(
        self,
        works_map: Dict[str, Dict[str, Any]],
        aliases: Dict[str, str],
        gf_idx: Any,
    ) -> Dict[str, Dict[str, Any]]:
        """在内存中合并本地 Gfriends 索引与女优别名归一表，生成 actor_key -> 解析信息 最终表（毫秒级）。"""
        rev_aliases = self._reverse_aliases_map(aliases)
        table: Dict[str, Dict[str, Any]] = {}
        for w in works_map.values():
            for a in w.get("actors") or []:
                raw_name = str(a.get("name") if isinstance(a, dict) else a or "").strip()
                if not raw_name:
                    continue
                thumb = str(a.get("thumb") or "").strip() if isinstance(a, dict) else ""
                cname = self._canonical_actor(raw_name, aliases)
                if not cname:
                    continue
                akey = actor_avatar_key(cname)
                entry = table.get(akey)
                if entry is None:
                    alias_list = rev_aliases.get(cname, ())
                    cand_names: List[str] = []
                    alias_keys: List[str] = []
                    for n in (raw_name, cname, *alias_list):
                        s = str(n or "").strip()
                        if s and s not in cand_names:
                            cand_names.append(s)
                            ak = actor_avatar_key(s)
                            if ak and ak != akey and ak not in alias_keys:
                                alias_keys.append(ak)
                    gf_url = gf_idx.lookup(cand_names) if gf_idx is not None else ""
                    table[akey] = {
                        "cname": cname,
                        "raw_name": raw_name,
                        "gfriends_url": gf_url or "",
                        "known_thumb": thumb,
                        "alias_keys": tuple(alias_keys),
                    }
                else:
                    if thumb and not entry["known_thumb"]:
                        entry["known_thumb"] = thumb
                    raw_key = actor_avatar_key(raw_name)
                    if raw_key and raw_key != akey and raw_key not in entry["alias_keys"]:
                        entry["alias_keys"] = (*entry["alias_keys"], raw_key)
                    if not entry["gfriends_url"] and gf_idx is not None:
                        gf_url = gf_idx.lookup((raw_name,))
                        if gf_url:
                            entry["gfriends_url"] = gf_url
        return table

    async def get_or_fetch_actor_avatar(self, actor_key: str) -> Optional[bytes]:
        """本地优先读取演员头像；未落盘时按内存最终表按需懒加载到本地缓存（同 key 并发去重）。"""
        akey = str(actor_key or "").strip()
        if not akey:
            return None
        data = await self.image_cache.read_avatar(akey)
        if data:
            return data

        snap = self._wall_snapshot
        if snap is None:
            snap = await self._get_wall_snapshot()
        entry = (snap.get("avatar_resolve_map") or {}).get(akey)
        if not entry:
            return None

        # 兼容旧别名（如日文原名）已有本地缓存，免重下直接迁移复用
        for legacy_key in entry.get("alias_keys") or ():
            legacy_bytes = await self.image_cache.read_avatar(legacy_key)
            if legacy_bytes:
                try:
                    await self.image_cache.save_avatar(akey, legacy_bytes)
                except Exception:
                    pass
                return legacy_bytes

        url = str(entry.get("gfriends_url") or entry.get("known_thumb") or "").strip()
        if not url:
            return None

        existing_fut = self._avatar_inflight.get(akey)
        if existing_fut is not None:
            return await existing_fut

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Optional[bytes]] = loop.create_future()
        self._avatar_inflight[akey] = fut
        try:
            async with self._lazy_avatar_sem:
                # 二次检查本地缓存，防止排队期间已被写入
                cached = await self.image_cache.read_avatar(akey)
                if cached:
                    fut.set_result(cached)
                    return cached
                cfg = self._settings_cache or await self.get_settings()
                whitelist = self._effective_image_whitelist(cfg)
                raw_bytes = await download_image_bytes(
                    url,
                    whitelist=whitelist,
                    metatube_base_url=cfg.metatube_url,
                    allowed_base_urls=(cfg.aeterna_base_url,),
                    token=cfg.metatube_token,
                    proxy=cfg.proxy,
                    timeout=cfg.timeout_seconds,
                    http_client=self._get_http_client(cfg.proxy, cfg.timeout_seconds),
                )
                cropped = crop_avatar_jpeg(raw_bytes, size=240) if raw_bytes else None
                if cropped:
                    await self.image_cache.save_avatar(akey, cropped)
                    try:
                        await self.storage.save_actor_meta(
                            akey,
                            {
                                "name": entry.get("cname") or "",
                                "status": "ok",
                                "thumb_url": url,
                                "source": "gfriends" if entry.get("gfriends_url") else "thumb",
                                "updated_at": int(time.time()),
                                "next_retry_at": 0,
                            },
                        )
                    except Exception:
                        pass
                fut.set_result(cropped)
                return cropped
        except Exception:
            if not fut.done():
                fut.set_result(None)
            return None
        finally:
            self._avatar_inflight.pop(akey, None)

    async def _ensure_work_actor_avatars(
        self,
        work: Dict[str, Any],
        cfg: PluginSettings,
        mt_client: Optional[MetaTubeClient],
    ) -> bool:
        """刮削阶段毫秒级查本地合并表回填 actors[].thumb（不再阻塞下载裁切，海报墙按需懒缓存）。"""
        actors = work.get("actors") or []
        if not actors:
            return False
        changed_thumb = False
        try:
            aliases, gf_idx = await asyncio.gather(
                self.get_effective_actor_aliases(cfg, allow_network=False),
                self._get_gfriends_index(cfg, allow_network=False),
            )
            if gf_idx is None:
                return False
            rev_aliases = self._reverse_aliases_map(aliases)
            updated_actors = list(actors)
            for idx, a in enumerate(updated_actors):
                raw_name = str(a.get("name") if isinstance(a, dict) else a or "").strip()
                if not raw_name:
                    continue
                cur_thumb = str(a.get("thumb") or "").strip() if isinstance(a, dict) else ""
                if cur_thumb:
                    continue
                cname = self._canonical_actor(raw_name, aliases)
                if not cname:
                    continue
                cand_names: List[str] = []
                for n in (raw_name, cname, *rev_aliases.get(cname, ())):
                    s = str(n or "").strip()
                    if s and s not in cand_names:
                        cand_names.append(s)
                resolved_url = gf_idx.lookup(cand_names) or ""
                if not resolved_url.startswith(("http://", "https://")):
                    continue
                if isinstance(a, dict):
                    new_entry = dict(a)
                    new_entry["thumb"] = resolved_url
                    updated_actors[idx] = new_entry
                else:
                    updated_actors[idx] = {"name": raw_name, "role": "", "thumb": resolved_url}
                changed_thumb = True
            if changed_thumb:
                work["actors"] = updated_actors
        except Exception:
            pass
        return changed_thumb

    async def start_sync_actor_avatars(
        self, *, force: bool = False, update_nfo: bool = True, async_run: bool = True
    ) -> Dict[str, Any]:
        """异步或同步启动演员头像补拉任务（防重复并发，async_run=True 时毫秒级返回）。"""
        if self._avatar_sync_task is not None and not self._avatar_sync_task.done():
            return {
                "started": False,
                "already_running": True,
                "status": self.get_avatar_sync_status(),
            }

        if not async_run:
            res = await self.sync_missing_actor_avatars(force=force, update_nfo=update_nfo)
            return {
                "started": True,
                "already_running": False,
                "status": self.get_avatar_sync_status(),
                **res,
            }

        now = int(time.time())
        st = self._blank_avatar_sync_status()
        st["running"] = True
        st["phase"] = "loading_index"
        st["started_at"] = now
        self._avatar_sync_status = st

        async def _bg_run() -> None:
            try:
                await self.sync_missing_actor_avatars(force=force, update_nfo=update_nfo)
            except asyncio.CancelledError:
                self._avatar_sync_status["running"] = False
                self._avatar_sync_status["phase"] = "cancelled"
                self._avatar_sync_status["finished_at"] = int(time.time())
            except Exception as exc:
                self.log.warning("后台补拉演员头像异常: %s", exc)
                self._avatar_sync_status["running"] = False
                self._avatar_sync_status["phase"] = "error"
                self._avatar_sync_status["error"] = str(exc)
                self._avatar_sync_status["finished_at"] = int(time.time())
                try:
                    await self.storage.append_log("error", f"补拉演员头像失败：{exc}")
                except Exception:
                    pass
            finally:
                if self._avatar_sync_status.get("running"):
                    self._avatar_sync_status["running"] = False
                    self._avatar_sync_status["finished_at"] = int(time.time())

        self._avatar_sync_task = asyncio.create_task(_bg_run(), name=f"{PLUGIN_ID}:sync-avatars")
        return {
            "started": True,
            "already_running": False,
            "status": self.get_avatar_sync_status(),
        }

    async def sync_missing_actor_avatars(
        self, *, force: bool = False, update_nfo: bool = False
    ) -> Dict[str, Any]:
        """为当前海报墙中尚无头像的存量已刮演员批量补拉头像（Gfriends 极速主源 + MetaTube 互补），分阶段实时更新进度。"""
        started_at = int(time.time())
        st = self._blank_avatar_sync_status()
        st["running"] = True
        st["phase"] = "loading_index"
        st["started_at"] = started_at
        self._avatar_sync_status = st

        try:
            cfg, works_map, cached = await asyncio.gather(
                self.get_settings(),
                self.storage.list_works(),
                self.image_cache.list_cached_avatars(),
            )
            aliases, genre_mapping = await asyncio.gather(
                self.get_effective_actor_aliases(cfg),
                self.get_effective_genre_mapping(cfg),
            )
            rev_aliases = self._reverse_aliases_map(aliases)
            actor_targets: Dict[str, Tuple[str, str, str]] = {}
            for w in works_map.values():
                for a in w.get("actors") or []:
                    raw_name = a.get("name") if isinstance(a, dict) else str(a)
                    thumb = str(a.get("thumb") or "").strip() if isinstance(a, dict) else ""
                    cname = self._canonical_actor(raw_name, aliases)
                    if not cname:
                        continue
                    akey = actor_avatar_key(cname)
                    if akey not in actor_targets:
                        actor_targets[akey] = (cname, str(raw_name or "").strip(), thumb)
                    elif thumb and not actor_targets[akey][2]:
                        actor_targets[akey] = (cname, actor_targets[akey][1], thumb)

            total_actors = len(actor_targets)
            to_fetch = [
                (akey, info)
                for akey, info in actor_targets.items()
                if force or akey not in cached
            ]
            already_cached = total_actors - len(to_fetch)

            st["total_actors"] = total_actors
            st["already_cached"] = already_cached
            st["total"] = len(to_fetch)

            if to_fetch:
                await self.storage.append_log(
                    "info",
                    f"开始补拉演员头像：共 {total_actors} 位，已有 {already_cached} 位，待补拉 {len(to_fetch)} 位",
                )

            # 阶段 1：预热 Gfriends Filetree 索引（仅一次网络/缓存检查，避免所有并发 Worker 挤在一起等）
            if to_fetch and cfg.gfriends_enabled and cfg.gfriends_base_url:
                gf_idx = await self._get_gfriends_index(cfg, allow_network=True)
                if gf_idx is not None:
                    st["gfriends_status"] = f"ok ({gf_idx.size})"
                else:
                    st["gfriends_status"] = "fallback_metatube"
                    await self.storage.append_log(
                        "warn",
                        f"Gfriends 索引加载失败（{cfg.gfriends_base_url}），已自动回退 MetaTube 补拉演员头像",
                    )

            # 阶段 2：并发抓取与裁切演员头像（逐条实时更新进度）
            st["phase"] = "fetching"
            mt_client: Optional[MetaTubeClient] = None
            owned_mt = False
            if cfg.metatube_avatar_fallback and cfg.metatube_url:
                mt_client, owned_mt = self._make_mt_client(cfg)
            sem = asyncio.Semaphore(max(4, min(int(cfg.concurrency) * 3, 12)))
            resolved_urls_by_key: Dict[str, str] = {}

            if update_nfo and already_cached > 0:
                for akey in actor_targets:
                    if akey in cached:
                        m = await self.storage.get_actor_meta(akey) or {}
                        if m.get("thumb_url"):
                            resolved_urls_by_key[akey] = str(m["thumb_url"])

            try:
                async def _fetch_one(akey: str, info: Tuple[str, str, str]) -> None:
                    cname, rname, thumb = info
                    async with sem:
                        try:
                            res = await self.ensure_actor_avatar(
                                cname,
                                raw_name=rname,
                                alias_names=rev_aliases.get(cname, ()),
                                known_thumb_url=thumb,
                                cfg=cfg,
                                mt_client=mt_client,
                                force=force,
                            )
                        except Exception:
                            res = {"ok": False, "thumb_url": "", "source": "error"}
                    st["current"] += 1
                    if res.get("ok"):
                        st["fetched"] += 1
                        src = str(res.get("source") or "")
                        if src in st["by_source"]:
                            st["by_source"][src] += 1
                        if res.get("thumb_url"):
                            resolved_urls_by_key[akey] = str(res["thumb_url"])
                    else:
                        st["missed"] += 1

                if to_fetch:
                    await asyncio.gather(*(_fetch_one(ak, info) for ak, info in to_fetch))
            finally:
                if owned_mt:
                    await mt_client.aclose()

            # 阶段 3：回填已刮作品 actors[].thumb 并可选重写 NFO + 刷新 MovieClaw 原生库演职员头像
            st["phase"] = "updating_nfo"
            updated_work_ids: set[str] = set()
            if resolved_urls_by_key:
                for wid, w in works_map.items():
                    actors = w.get("actors") or []
                    if not actors:
                        continue
                    new_actors = list(actors)
                    w_changed = False
                    for idx, a in enumerate(new_actors):
                        raw_name = a.get("name") if isinstance(a, dict) else str(a)
                        cur_thumb = str(a.get("thumb") or "").strip() if isinstance(a, dict) else ""
                        if cur_thumb:
                            continue
                        cname = self._canonical_actor(raw_name, aliases)
                        akey = actor_avatar_key(cname) if cname else ""
                        rurl = resolved_urls_by_key.get(akey, "")
                        if rurl.startswith(("http://", "https://")):
                            if isinstance(a, dict):
                                entry = dict(a)
                                entry["thumb"] = rurl
                                new_actors[idx] = entry
                            else:
                                new_actors[idx] = {"name": str(raw_name).strip(), "role": "", "thumb": rurl}
                            w_changed = True
                    if w_changed:
                        w["actors"] = new_actors
                        await self.storage.save_work(wid, w)
                        st["works_updated"] += 1
                        updated_work_ids.add(wid)

            if update_nfo and updated_work_ids:
                bound_cfgs = await self.storage.list_library_configs()
                nfo_jobs: List[Tuple[int, Dict[str, Any], Dict[str, Any]]] = []
                for lid, lcfg in bound_cfgs.items():
                    if not lcfg.get("write_nfo", True):
                        continue
                    mc_lib = await self.adapter.get_library(lid)
                    items = await self.storage.list_items(lid)
                    sample_paths = [str(it.get("file_path") or "") for it in items.values() if it.get("file_path")]
                    diag = diagnose_library(mc_lib, sample_file_paths=sample_paths)
                    if not diag.can_write_sidecar:
                        continue
                    for it in items.values():
                        wid = str(it.get("work_id") or "")
                        if wid in updated_work_ids and it.get("file_path") and wid in works_map:
                            nfo_jobs.append((lid, it, works_map[wid]))

                st["nfo_total"] = len(nfo_jobs)
                nfo_sem = asyncio.Semaphore(4)

                async def _rewrite_one_nfo(lid: int, it: Dict[str, Any], w: Dict[str, Any]) -> None:
                    async with nfo_sem:
                        paths = sidecar_paths_for(str(it["file_path"]))
                        nfo_work = self._prepare_work_for_nfo(w, cfg, aliases, genre_mapping)
                        nfo_xml = render_nfo(nfo_work, part_index=it.get("part_index"))
                        if await self.adapter.write_text(paths["nfo"], nfo_xml):
                            st["nfo_rewritten"] += 1
                            try:
                                await self.adapter.refresh_item_metadata(lid, int(it["mc_item_id"]))
                            except Exception:
                                pass
                        st["nfo_current"] += 1

                if nfo_jobs:
                    await asyncio.gather(*(_rewrite_one_nfo(lid, it, w) for lid, it, w in nfo_jobs))

            st["phase"] = "done"
            st["running"] = False
            st["finished_at"] = int(time.time())

            await self.storage.append_log(
                "info",
                (
                    f"补拉演员头像完成：共 {total_actors} 位，已有 {already_cached} 位，新补齐 {st['fetched']} 位"
                    f"（Gfriends {st['by_source']['gfriends']} / MetaTube {st['by_source']['metatube']}），"
                    f"暂未找到 {st['missed']} 位，回填作品 {st['works_updated']} 部，更新 NFO {st['nfo_rewritten']} 条"
                ),
            )
            return {
                "total_actors": total_actors,
                "already_cached": already_cached,
                "fetched": st["fetched"],
                "missed": st["missed"],
                "by_source": dict(st["by_source"]),
                "works_updated": st["works_updated"],
                "nfo_rewritten": st["nfo_rewritten"],
            }
        except Exception as exc:
            st["phase"] = "error"
            st["error"] = str(exc)
            st["running"] = False
            st["finished_at"] = int(time.time())
            raise
        finally:
            if self._wall_snapshot is not None:
                self._wall_snapshot["views"].clear()
            if st.get("running"):
                st["running"] = False
                st["finished_at"] = int(time.time())

    # ---- Sidecar Writer + Native Refresh ----
    async def _write_sidecars_and_refresh(
        self,
        mc_library_id: int,
        item: Dict[str, Any],
        work: Dict[str, Any],
        lib_cfg: Dict[str, Any],
        diag: LibraryDiagnosis,
        *,
        poster_bytes: Optional[bytes] = None,
        fanart_bytes: Optional[bytes] = None,
        trigger_refresh: bool = True,
    ) -> Dict[str, Any]:
        file_path = str(item.get("file_path") or "")
        if not diag.can_write_sidecar or not file_path or is_unwritable_root_cloud_path(file_path):
            return {
                "written_nfo": False,
                "written_poster": False,
                "written_fanart": False,
                "refreshed": False,
                "skipped_reason": "cloud_no_root" if not diag.can_write_sidecar else "no_path",
            }

        paths = sidecar_paths_for(file_path)
        written_nfo = False
        written_poster = False
        written_fanart = False

        if lib_cfg.get("write_nfo", True):
            cfg_nfo = await self.get_settings()
            if cfg_nfo.mapping_apply_nfo:
                nfo_aliases, nfo_genres = await asyncio.gather(
                    self.get_effective_actor_aliases(cfg_nfo),
                    self.get_effective_genre_mapping(cfg_nfo),
                )
                nfo_work = self._prepare_work_for_nfo(work, cfg_nfo, nfo_aliases, nfo_genres)
            else:
                nfo_work = work
            nfo_xml = render_nfo(nfo_work, part_index=item.get("part_index"))
            written_nfo = await self.adapter.write_text(paths["nfo"], nfo_xml)

        if lib_cfg.get("write_artwork", True):
            safe_id = safe_work_id(str(work.get("work_id") or work.get("code") or ""))
            ver = int(work.get("image_version") or 1)
            p_data = poster_bytes or await self.image_cache.read(safe_id, "poster", ver)
            f_data = fanart_bytes or await self.image_cache.read(safe_id, "fanart", ver)
            if p_data:
                written_poster = await self.adapter.write_bytes(paths["poster"], p_data)
            if f_data:
                written_fanart = await self.adapter.write_bytes(paths["fanart"], f_data)

        refreshed = False
        if trigger_refresh and (written_nfo or written_poster or written_fanart):
            try:
                await self.adapter.refresh_item_metadata(mc_library_id, int(item["mc_item_id"]))
                refreshed = True
            except Exception as exc:
                self.log.warning(
                    "触发 MovieClaw refresh-metadata 失败 (lib=%s, item=%s): %s",
                    mc_library_id,
                    item.get("mc_item_id"),
                    exc,
                )

        return {
            "written_nfo": written_nfo,
            "written_poster": written_poster,
            "written_fanart": written_fanart,
            "refreshed": refreshed,
            "skipped_reason": "",
        }

    # ---- Core Sync & Concurrent Scrape ----
    async def enqueue_sync_job(
        self,
        mc_library_id: int,
        *,
        force: bool = False,
        only_retry_failed: bool = False,
    ) -> Dict[str, Any]:
        if self.jobs_client is not None:
            ref = await self.jobs_client.create(
                JOB_TYPE_SYNC,
                input={
                    "mc_library_id": int(mc_library_id),
                    "force": bool(force),
                    "only_retry_failed": bool(only_retry_failed),
                },
                subject=f"MetaTube 刮削媒体库 #{mc_library_id}",
                dedupe_key=f"{JOB_TYPE_SYNC}:{int(mc_library_id)}",
            )
            job_id = str(getattr(ref, "id", ref))
            summary = {
                "job_id": job_id,
                "mc_library_id": int(mc_library_id),
                "status": "queued",
                "created_at": int(time.time()),
                "force": bool(force),
                "only_retry_failed": bool(only_retry_failed),
            }
            await self.storage.upsert_job_summary(summary)
            # 轻量标记库列表统计过期，绝不清空重型作品/条目内存快照
            self._mc_libs_expires = 0.0
            return {"queued": True, "job_id": job_id}
        result = await self.sync_and_scrape_library(
            mc_library_id, force=force, only_retry_failed=only_retry_failed
        )
        return {"queued": False, "result": result}

    async def run_sync_job_handler(self, job_ctx: Any, data: Dict[str, Any]) -> Dict[str, Any]:
        mc_library_id = int(data["mc_library_id"])
        force = bool(data.get("force", False))
        only_retry_failed = bool(data.get("only_retry_failed", False))
        return await self.sync_and_scrape_library(
            mc_library_id,
            force=force,
            only_retry_failed=only_retry_failed,
            job_ctx=job_ctx,
        )

    async def sync_and_scrape_library(
        self,
        mc_library_id: int,
        *,
        force: bool = False,
        only_retry_failed: bool = False,
        job_ctx: Any = None,
    ) -> Dict[str, Any]:
        async with self._lib_lock(mc_library_id):
            started_at = int(time.time())
            job_id = str(getattr(job_ctx, "job_id", f"inline-{mc_library_id}-{started_at}"))
            cfg = await self.get_settings()
            lib_cfg = await self.storage.get_library_config(mc_library_id)
            if lib_cfg is None:
                bound = await self.bind_library({"mc_library_id": mc_library_id})
                lib_cfg = bound["config"]

            mc_lib = await self.adapter.get_library(mc_library_id)
            if not mc_lib:
                raise ValueError(f"MovieClaw 媒体库 #{mc_library_id} 不存在")

            lib_name = str(mc_lib.get("name") or f"Library #{mc_library_id}")
            existing_items = await self.storage.list_items(mc_library_id)

            async def _push_progress(
                *,
                mode: str,
                phase: str,
                message: str,
                current: Optional[int] = None,
                total: Optional[int] = None,
                percent: Optional[float] = None,
            ) -> None:
                if job_ctx is None:
                    return
                try:
                    kwargs: Dict[str, Any] = {
                        "mode": mode,
                        "phase": phase,
                        "message": message,
                    }
                    if current is not None:
                        kwargs["current"] = int(current)
                    if total is not None:
                        kwargs["total"] = int(total)
                    if percent is not None:
                        kwargs["percent"] = float(percent)
                    await job_ctx.update_progress(**kwargs)
                except Exception:
                    pass

            await _push_progress(
                mode="indeterminate",
                phase="sync",
                message=f"正在拉取「{lib_name}」条目清单…",
            )

            async def _on_list_page(count: int) -> None:
                await _push_progress(
                    mode="indeterminate",
                    phase="sync",
                    message=f"正在拉取「{lib_name}」清单（已读取 {count} 条）…",
                )

            try:
                live_list = await self.adapter.list_library_items(mc_library_id, on_page=_on_list_page)
            except Exception as exc:
                msg = f"拉取媒体库 #{mc_library_id} 列表失败（已中止本轮，不推进失联计数）：{exc}"
                await self.storage.append_log("error", msg, library_id=mc_library_id)
                raise RuntimeError(msg) from exc

            # 空列表瞬断熔断保护
            if not live_list and existing_items:
                msg = (
                    f"媒体库「{lib_name}」本次返回空列表，"
                    f"但台账已有 {len(existing_items)} 条记录；疑似网盘/挂载瞬断，已中止本轮保护台账。"
                )
                await self.storage.append_log("warn", msg, library_id=mc_library_id)
                diag = diagnose_library(mc_lib)
                return {
                    "mc_library_id": mc_library_id,
                    "aborted_empty_protection": True,
                    "diagnosis": diag.to_dict(),
                    "message": msg,
                }

            valid_rows: List[Tuple[int, Dict[str, Any]]] = []
            seen_ids: set[int] = set()
            for row in live_list:
                iid = int(row.get("media_item_id") or row.get("id") or 0)
                if iid > 0:
                    seen_ids.add(iid)
                    valid_rows.append((iid, row))

            total_live = len(valid_rows)
            await _push_progress(
                mode="indeterminate",
                phase="sync",
                message=f"已获取「{lib_name}」共 {total_live} 条，开始增量筛选…",
            )

            # 轻量库诊断：优先复用已有 file_path，不足时最多抽样 1~3 条 get_library_item（绝不前置全量拉详情）
            sample_paths: List[str] = []
            for it in existing_items.values():
                fp = str(it.get("file_path") or "").strip()
                if fp:
                    sample_paths.append(fp)
                    if len(sample_paths) >= DIAGNOSIS_SAMPLE_LIMIT:
                        break
            if len(sample_paths) < DIAGNOSIS_SAMPLE_LIMIT:
                for _, row in valid_rows:
                    fp = str(row.get("file_path") or "").strip()
                    if fp and fp not in sample_paths:
                        sample_paths.append(fp)
                        if len(sample_paths) >= DIAGNOSIS_SAMPLE_LIMIT:
                            break

            prefetched_details: Dict[int, Dict[str, Any]] = {}
            if not sample_paths and valid_rows:
                for iid, _ in valid_rows[:DIAGNOSIS_SAMPLE_LIMIT]:
                    try:
                        det = await self.adapter.get_library_item(mc_library_id, iid)
                    except Exception:
                        det = {}
                    prefetched_details[iid] = det
                    files_list = det.get("files") or []
                    if isinstance(files_list, list) and files_list and isinstance(files_list[0], dict):
                        fp = str(files_list[0].get("file_path") or "").strip()
                        if fp:
                            sample_paths.append(fp)

            diag = diagnose_library(mc_lib, sample_file_paths=sample_paths)

            # 失联对账：仅对 missing_streak 实际变化的条目批量写盘
            missing_marked = 0
            missing_updates: List[Dict[str, Any]] = []
            for old_id, old_item in existing_items.items():
                if old_id in seen_ids:
                    continue
                streak = int(old_item.get("missing_streak") or 0) + 1
                updated_old = dict(old_item)
                updated_old["missing_streak"] = streak
                if streak >= MISSING_STREAK_THRESHOLD:
                    if updated_old.get("status") != "missing":
                        missing_marked += 1
                    updated_old["status"] = "missing"
                missing_updates.append(updated_old)
            if missing_updates:
                await self.storage.save_items_batch(mc_library_id, missing_updates)

            # 内存增量预筛选：已入账且无需处理的条目 0 次 get_library_item、0 次写盘 IPC
            existing_work_ids: set[str] = set()
            if not force and lib_cfg.get("skip_scraped", True) and existing_items:
                works_map = await self.storage.list_works()
                existing_work_ids = set(works_map.keys())

            want_sidecar = bool(lib_cfg.get("write_nfo", True) or lib_cfg.get("write_artwork", True))
            work_queue_rows: List[Tuple[int, Dict[str, Any]]] = []
            pre_skipped = 0

            for iid, row in valid_rows:
                prev = existing_items.get(iid)
                prev_status = str((prev or {}).get("status") or "")
                prev_streak = int((prev or {}).get("missing_streak") or 0)

                if only_retry_failed:
                    if prev is None or prev_status not in ("failed", "ambiguous"):
                        pre_skipped += 1
                        continue
                elif not force and prev is not None:
                    if prev_status == "ignored" and prev_streak == 0:
                        pre_skipped += 1
                        continue
                    if (
                        lib_cfg.get("skip_scraped", True)
                        and prev_status == "ready"
                        and prev.get("file_path")
                        and str(prev.get("work_id") or "") in existing_work_ids
                        and prev_streak == 0
                    ):
                        needs_sidecar = diag.can_write_sidecar and not prev.get("sidecar_written") and want_sidecar
                        needs_degrade_tag = (not diag.can_write_sidecar) and prev.get("sidecar_skipped_reason") != "cloud_no_root"
                        if not needs_sidecar and not needs_degrade_tag:
                            pre_skipped += 1
                            continue

                work_queue_rows.append((iid, row))

            work_total = len(work_queue_rows)
            now_ts = int(time.time())

            stats: Dict[str, Any] = {
                "total": total_live,
                "pending_work": work_total,
                "scraped": 0,
                "reused_nfo": 0,
                "skipped": pre_skipped,
                "needs_manual": 0,
                "ambiguous": 0,
                "failed": 0,
                "sidecars_written": 0,
                "native_refreshed": 0,
                "missing_marked": missing_marked,
                "concurrency": cfg.concurrency,
            }

            if work_total == 0:
                await _push_progress(
                    mode="determinate",
                    phase="scrape",
                    message=f"「{diag.name}」全部 {total_live} 条已是最新，无需重复刮削",
                    current=max(1, total_live),
                    total=max(1, total_live),
                    percent=100.0,
                )
            else:
                await _push_progress(
                    mode="determinate",
                    phase="scrape",
                    message=f"已获取「{diag.name}」共 {total_live} 条（跳过 {pre_skipped} 条），开始处理 {work_total} 条…",
                    current=0,
                    total=work_total,
                    percent=0.0,
                )

            mt_client, owned_mt = self._make_mt_client(cfg)
            done_work = 0
            cancelled = False
            progress_lock = asyncio.Lock()
            flush_lock = asyncio.Lock()
            pending_saves: List[Dict[str, Any]] = []
            last_progress_ts = 0.0

            async def _flush_pending_saves(*, force_flush: bool = False) -> None:
                batch: List[Dict[str, Any]] = []
                async with flush_lock:
                    if not pending_saves:
                        return
                    if not force_flush and len(pending_saves) < ITEM_FLUSH_BATCH_SIZE:
                        return
                    batch = list(pending_saves)
                    pending_saves.clear()
                if batch:
                    await self.storage.save_items_batch(mc_library_id, batch)

            async def _enqueue_save(rec: Dict[str, Any]) -> None:
                should_flush = False
                async with flush_lock:
                    pending_saves.append(dict(rec))
                    if len(pending_saves) >= ITEM_FLUSH_BATCH_SIZE or work_total <= ITEM_FLUSH_BATCH_SIZE:
                        should_flush = True
                if should_flush:
                    await _flush_pending_saves(force_flush=True)

            async def _report_worker_progress(label: str) -> None:
                nonlocal last_progress_ts
                if job_ctx is None or work_total <= 0:
                    return
                now_mono = time.monotonic()
                due = False
                async with progress_lock:
                    cur = done_work
                    if cur == 1 or cur >= work_total or (now_mono - last_progress_ts) >= 0.5:
                        last_progress_ts = now_mono
                        due = True
                if not due:
                    return
                pct = round(cur * 100.0 / max(1, work_total), 1)
                await _push_progress(
                    mode="determinate",
                    phase="scrape",
                    message=f"正在刮削「{diag.name}」{cur}/{work_total} · {label[:40]}",
                    current=cur,
                    total=work_total,
                    percent=pct,
                )

            async def _build_record_on_demand(iid: int, row: Dict[str, Any]) -> Dict[str, Any]:
                prev = existing_items.get(iid) or {}
                det = prefetched_details.get(iid)
                cached_path = str(prev.get("file_path") or row.get("file_path") or "").strip()
                if det is None and (not cached_path or force):
                    try:
                        det = await self.adapter.get_library_item(mc_library_id, iid)
                    except Exception:
                        det = {}
                det = det or {}
                files_list = det.get("files") or []
                primary_file = files_list[0] if isinstance(files_list, list) and files_list and isinstance(files_list[0], dict) else {}
                file_path = str(primary_file.get("file_path") or cached_path or "")
                file_name = str(
                    primary_file.get("file_name")
                    or prev.get("filename")
                    or (file_path.replace("\\", "/").split("/")[-1] if file_path else "")
                    or row.get("title")
                    or ""
                )
                manual_code = prev.get("manual_code")
                parsed = extract_code(file_name, file_path)
                norm_code = manual_code or parsed.norm_code

                return {
                    "mc_library_id": mc_library_id,
                    "mc_item_id": iid,
                    "mc_file_id": primary_file.get("id") or prev.get("mc_file_id"),
                    "mc_title": str(det.get("title") or row.get("title") or prev.get("mc_title") or file_name),
                    "file_path": file_path,
                    "filename": file_name,
                    "size_bytes": int(primary_file.get("size_bytes") or det.get("total_size_bytes") or prev.get("size_bytes") or 0),
                    "is_cloud_file": (
                        bool(primary_file.get("cloud"))
                        or bool(prev.get("is_cloud_file"))
                        or ("/.movieclaw-cloud/" in file_path.replace("\\", "/"))
                    ),
                    "raw_code": parsed.raw_code,
                    "norm_code": norm_code,
                    "manual_code": manual_code,
                    "category": parsed.category,
                    "part_index": parsed.part_index,
                    "has_csub": parsed.has_csub,
                    "is_uncensored": parsed.is_uncensored,
                    "is_cracked": parsed.is_cracked,
                    "status": prev.get("status") or ("pending" if norm_code else "needs_manual"),
                    "work_id": prev.get("work_id"),
                    "sidecar_written": bool(prev.get("sidecar_written", False)),
                    "sidecar_skipped_reason": str(prev.get("sidecar_skipped_reason") or ""),
                    "last_error": str(prev.get("last_error") or ""),
                    "missing_streak": 0,
                    "last_seen_at": now_ts,
                }

            queue: asyncio.Queue[Tuple[int, Dict[str, Any]]] = asyncio.Queue()
            for item_pair in work_queue_rows:
                queue.put_nowait(item_pair)

            cancel_event = asyncio.Event()

            async def _worker() -> None:
                nonlocal done_work, cancelled
                while not cancel_event.is_set():
                    try:
                        iid, row = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    if job_ctx is not None:
                        try:
                            if await job_ctx.cancel_requested():
                                cancelled = True
                                cancel_event.set()
                                return
                        except Exception:
                            pass

                    rec = await _build_record_on_demand(iid, row)
                    status = str(rec.get("status") or "pending")
                    label = str(rec.get("norm_code") or rec.get("filename") or f"#{iid}")

                    # 1. 已刮削（仅需补写旁车或更新失联/降级标记）
                    if (
                        not force
                        and lib_cfg.get("skip_scraped", True)
                        and status == "ready"
                        and rec.get("work_id")
                    ):
                        work = await self.storage.get_work(str(rec["work_id"]))
                        if work is not None:
                            if diag.can_write_sidecar and not rec.get("sidecar_written") and want_sidecar:
                                sw = await self._write_sidecars_and_refresh(
                                    mc_library_id,
                                    rec,
                                    work,
                                    lib_cfg,
                                    diag,
                                    trigger_refresh=True,
                                )
                                if sw["written_nfo"] or sw["written_poster"] or sw["written_fanart"]:
                                    rec["sidecar_written"] = True
                                    async with progress_lock:
                                        stats["sidecars_written"] += 1
                                if sw["refreshed"]:
                                    async with progress_lock:
                                        stats["native_refreshed"] += 1
                            elif not diag.can_write_sidecar:
                                rec["sidecar_skipped_reason"] = "cloud_no_root"
                            await _enqueue_save(rec)
                            async with progress_lock:
                                stats["skipped"] += 1
                                done_work += 1
                            await _report_worker_progress(label)
                            continue

                    # 2. 优先尝试复用本地已有 NFO（MDCx / JavSP）
                    if (
                        not force
                        and lib_cfg.get("reuse_local_nfo", True)
                        and diag.can_write_sidecar
                        and rec.get("file_path")
                    ):
                        reused = await self._try_reuse_local_nfo(
                            mc_library_id,
                            rec,
                            lib_cfg,
                            diag,
                            cfg,
                            trigger_refresh=True,
                        )
                        if reused is not None:
                            await _enqueue_save(reused["item"])
                            async with progress_lock:
                                stats["reused_nfo"] += 1
                                if reused.get("sidecar_written"):
                                    stats["sidecars_written"] += 1
                                if reused.get("refreshed"):
                                    stats["native_refreshed"] += 1
                                done_work += 1
                            await _report_worker_progress(str(reused["item"].get("norm_code") or label))
                            continue

                    # 3. 无有效番号 -> 待人工指定
                    norm_code = rec.get("norm_code")
                    if not norm_code:
                        rec["status"] = "needs_manual"
                        rec["last_error"] = "文件名未能解析出标准番号，请手工指定番号"
                        await _enqueue_save(rec)
                        async with progress_lock:
                            stats["needs_manual"] += 1
                            done_work += 1
                        await _report_worker_progress(label)
                        continue

                    # 4. MetaTube 刮削（Worker 池天然限制并发数 = cfg.concurrency）
                    if job_ctx is not None:
                        try:
                            if await job_ctx.cancel_requested():
                                cancelled = True
                                cancel_event.set()
                                return
                        except Exception:
                            pass

                    outcome = await self._scrape_record_with_metatube(
                        mc_library_id,
                        rec,
                        lib_cfg,
                        diag,
                        cfg,
                        mt_client,
                        force=force or only_retry_failed,
                        trigger_refresh=True,
                        persist_item=False,
                    )
                    await _enqueue_save(rec)

                    async with progress_lock:
                        kind = outcome["kind"]
                        if kind == "ready":
                            stats["scraped"] += 1
                        elif kind == "ambiguous":
                            stats["ambiguous"] += 1
                        elif kind == "skipped_cooldown":
                            stats["skipped"] += 1
                        else:
                            stats["failed"] += 1
                        if outcome.get("sidecar_written"):
                            stats["sidecars_written"] += 1
                        if outcome.get("refreshed"):
                            stats["native_refreshed"] += 1
                        done_work += 1
                    await _report_worker_progress(str(norm_code))

            try:
                if work_total > 0:
                    worker_count = max(1, min(int(cfg.concurrency), work_total))
                    workers = [asyncio.create_task(_worker()) for _ in range(worker_count)]
                    try:
                        await asyncio.gather(*workers)
                    except asyncio.CancelledError:
                        cancelled = True
                        cancel_event.set()
                        for w in workers:
                            if not w.done():
                                w.cancel()
                        await asyncio.gather(*workers, return_exceptions=True)
                        raise
            finally:
                # 无论完成、取消还是异常，始终强制落盘已完成条目（断点续刮 0 丢进度）
                await _flush_pending_saves(force_flush=True)
                if owned_mt:
                    await mt_client.aclose()

            lib_cfg["last_sync_at"] = int(time.time())
            lib_cfg["last_sync_summary"] = stats
            await self.storage.save_library_config(mc_library_id, lib_cfg)

            summary = {
                "job_id": job_id,
                "mc_library_id": mc_library_id,
                "library_name": diag.name,
                "status": "cancelled" if cancelled else "completed",
                "started_at": started_at,
                "finished_at": int(time.time()),
                "diagnosis": diag.to_dict(),
                "stats": stats,
            }
            await self.storage.upsert_job_summary(summary)
            # 轻量标记库列表统计过期，绝不清空重型作品/条目内存快照
            self._mc_libs_expires = 0.0
            await self.storage.append_log(
                "warn" if cancelled else "info",
                (
                    f"{'已中止并保存断点' if cancelled else '完成'}「{diag.name}」({diag.source_mode}) 刮削：总计 {stats['total']}，"
                    f"新刮 {stats['scraped']}，复用旧 NFO {stats['reused_nfo']}，跳过 {stats['skipped']}，"
                    f"旁车 {stats['sidecars_written']}，待手工 {stats['needs_manual']}，"
                    f"歧义 {stats['ambiguous']}，失败 {stats['failed']}"
                ),
                library_id=mc_library_id,
            )
            return summary

    async def _report_progress(self, job_ctx: Any, current: int, total: int, filename: str) -> None:
        if job_ctx is None:
            return
        try:
            if current == total or job_ctx.progress_due(min_interval=0.5):
                await job_ctx.update_progress(
                    mode="determinate",
                    phase="scrape",
                    message=f"正在刮削 ({current}/{total})：{filename[:40]}",
                    current=current,
                    total=max(1, total),
                )
        except Exception:
            pass

    async def _try_reuse_local_nfo(
        self,
        mc_library_id: int,
        rec: Dict[str, Any],
        lib_cfg: Dict[str, Any],
        diag: LibraryDiagnosis,
        cfg: PluginSettings,
        *,
        trigger_refresh: bool = True,
    ) -> Optional[Dict[str, Any]]:
        paths = sidecar_paths_for(str(rec.get("file_path") or ""))
        nfo_text = await self.adapter.read_text(paths["nfo"])
        if not nfo_text:
            return None
        parsed_nfo = parse_nfo(nfo_text)
        if not parsed_nfo:
            return None

        code = parsed_nfo.get("code") or rec.get("norm_code") or f"LOCAL-{rec['mc_item_id']}"
        work_id = safe_work_id(code)
        existing_work = await self.storage.get_work(work_id)
        incoming = dict(parsed_nfo)
        incoming["code"] = code
        work = _merge_work_with_locks(
            existing_work,
            incoming,
            meta_source="local_nfo",
            crop_mode=cfg.image_crop_mode,
        )
        work["work_id"] = work_id

        # 顺带复用同目录本地海报/背景图进私密海报墙缓存
        local_poster = None
        for p_cand in (paths["poster"], paths["alt_poster_jpg"], paths["dir_poster"]):
            local_poster = await self.adapter.read_bytes(p_cand)
            if local_poster:
                break
        local_fanart = None
        for f_cand in (paths["fanart"], paths["dir_fanart"]):
            local_fanart = await self.adapter.read_bytes(f_cand)
            if local_fanart:
                break

        poster_b, fanart_b, ver = await self._fetch_and_cache_images(
            work_id,
            work,
            cfg,
            None,
            local_poster_bytes=local_poster,
            local_fanart_bytes=local_fanart,
        )
        work["image_version"] = ver
        work["has_poster"] = bool(poster_b) or await self.image_cache.exists(safe_work_id(work_id), "poster", ver)
        work["has_fanart"] = bool(fanart_b) or await self.image_cache.exists(safe_work_id(work_id), "fanart", ver)
        await self.storage.save_work(work_id, work)

        rec["norm_code"] = code
        rec["work_id"] = work_id
        rec["status"] = "ready"
        rec["last_error"] = ""
        rec["sidecar_written"] = True
        rec["sidecar_skipped_reason"] = ""

        refreshed = False
        if trigger_refresh:
            try:
                await self.adapter.refresh_item_metadata(mc_library_id, int(rec["mc_item_id"]))
                refreshed = True
            except Exception:
                pass

        return {"item": rec, "work": work, "sidecar_written": True, "refreshed": refreshed}

    async def _fetch_metatube_normalized(
        self,
        norm_code: str,
        cfg: PluginSettings,
        mt_client: MetaTubeClient,
        *,
        explicit_provider: Optional[str] = None,
        explicit_movie_id: Optional[str] = None,
    ) -> Tuple[str, Optional[Dict[str, Any]], List[Dict[str, Any]], str, str]:
        """MetaTube 搜索+详情归一化。返回 (kind, normalized, candidates, error_message, error_kind)。

        kind: ready / not_found / ambiguous / failed
        """
        provider = explicit_provider or ""
        movie_id = explicit_movie_id or ""
        try:
            if not (provider and movie_id):
                candidates = await mt_client.search_movies(norm_code, fallback=cfg.fallback_search)
                if not candidates:
                    return ("not_found", None, [], f"MetaTube 未找到番号 {norm_code}", "not_found")
                exact = [c for c in candidates if _code_matches_exact(norm_code, c)]
                if len(exact) >= 1:
                    chosen = exact[0]
                elif len(candidates) == 1:
                    chosen = candidates[0]
                else:
                    return (
                        "ambiguous",
                        None,
                        candidates[:10],
                        f"番号 {norm_code} 命中 {len(candidates)} 个候选，请人工确认",
                        "multiple_candidates",
                    )
                provider = str(chosen.get("provider") or "").strip()
                movie_id = str(chosen.get("id") or chosen.get("number") or "").strip()
            raw_movie = await mt_client.get_movie(provider, movie_id, lazy=True)
            if not raw_movie:
                raise MetaTubeError(
                    f"MetaTube 详情接口未返回数据 ({provider}/{movie_id})",
                    error_kind="empty_detail",
                )
            return ("ready", normalize_metatube_movie(raw_movie, fallback_code=norm_code), [], "", "")
        except MetaTubeError as exc:
            return ("failed", None, [], str(exc), exc.error_kind)

    async def _scrape_aeterna_normalized(
        self, norm_code: str, cfg: PluginSettings
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        """Aeterna 刮削：先本地并发档，未命中/字段不全再联网串行补全。

        返回 (normalized or None, error_message)。联网单槽用引擎级锁串行化，
        503 busy 按 Retry-After 重试最多 3 次。
        """
        client = self._make_aeterna_client(cfg)
        local_norm: Optional[Dict[str, Any]] = None
        try:
            try:
                raw_local = await client.scrape(norm_code, online=False)
            except AeternaError as exc:
                return None, str(exc)
            if raw_local:
                local_norm = normalize_aeterna_movie(raw_local, fallback_code=norm_code)
                if not missing_key_fields(local_norm):
                    return local_norm, ""
            # 未命中或字段不全 -> 联网补全（串行 + busy 重试）
            online_norm: Optional[Dict[str, Any]] = None
            online_error = ""
            async with self._aeterna_online_lock:
                for attempt in range(3):
                    try:
                        raw_online = await client.scrape(norm_code, online=True)
                        if raw_online:
                            online_norm = normalize_aeterna_movie(raw_online, fallback_code=norm_code)
                        break
                    except AeternaError as exc:
                        online_error = str(exc)
                        if exc.error_kind == "busy" and attempt < 2:
                            await asyncio.sleep(exc.retry_after if exc.retry_after else (2.0 * (attempt + 1)))
                            continue
                        break
            if online_norm is not None:
                if local_norm is not None:
                    return merge_work_fields(online_norm, local_norm), ""
                return online_norm, ""
            if local_norm is not None:
                return local_norm, online_error
            return None, online_error or f"Aeterna 未找到番号 {norm_code}"
        finally:
            await client.aclose()

    async def _scrape_record_with_metatube(
        self,
        mc_library_id: int,
        rec: Dict[str, Any],
        lib_cfg: Dict[str, Any],
        diag: LibraryDiagnosis,
        cfg: PluginSettings,
        mt_client: MetaTubeClient,
        *,
        force: bool = False,
        explicit_provider: Optional[str] = None,
        explicit_movie_id: Optional[str] = None,
        trigger_refresh: bool = True,
        persist_item: bool = True,
    ) -> Dict[str, Any]:
        """刮削单条：Aeterna 为主、MetaTube 字段合并兜底；未配置 Aeterna 时保持原 MetaTube 行为。

        兜底策略选字段合并而非整条替换：Aeterna 本地档常缺中文标题/简介/类型，
        整条替换会丢掉 Aeterna 的中文演员名/头像与图片代理；字段合并以 Aeterna 为主、
        仅补缺失字段，provider 保持 aeterna 以便图片走 Aeterna 同源下载。
        Aeterna 已命中但 MetaTube 兜底未命中/多候选/报错时，保留 Aeterna 结果不判失败。
        """
        norm_code = str(rec.get("norm_code") or "").upper()
        iid = int(rec["mc_item_id"])
        work_id = safe_work_id(norm_code)

        # 冷却检查（非强制模式）
        if not force and not explicit_provider:
            attempt = await self.storage.get_attempt(norm_code)
            if attempt and int(attempt.get("next_retry_at") or 0) > int(time.time()):
                if attempt.get("status") in ("failed", "ambiguous"):
                    rec["status"] = attempt["status"]
                    rec["last_error"] = str(attempt.get("error_message") or "冷却中")
                    if persist_item:
                        await self.storage.save_item(mc_library_id, iid, rec)
                    return {"kind": "skipped_cooldown"}

        async with self._code_lock(norm_code):
            # 同批次分卷 CD1/CD2 复用刚刮好的作品
            if not force and not explicit_provider:
                existing_work = await self.storage.get_work(work_id)
                if existing_work and existing_work.get("meta_source") in (
                    "metatube",
                    "aeterna",
                    "aeterna+metatube",
                ):
                    sw = await self._write_sidecars_and_refresh(
                        mc_library_id,
                        rec,
                        existing_work,
                        lib_cfg,
                        diag,
                        trigger_refresh=trigger_refresh,
                    )
                    rec["work_id"] = work_id
                    rec["status"] = "ready"
                    rec["last_error"] = ""
                    rec["sidecar_written"] = bool(sw["written_nfo"] or sw["written_poster"] or sw["written_fanart"])
                    rec["sidecar_skipped_reason"] = sw["skipped_reason"]
                    if persist_item:
                        await self.storage.save_item(mc_library_id, iid, rec)
                    return {
                        "kind": "ready",
                        "sidecar_written": rec["sidecar_written"],
                        "refreshed": sw["refreshed"],
                    }

            normalized: Optional[Dict[str, Any]] = None
            meta_source = "metatube"
            aeterna_error = ""

            # 1. Aeterna 主源（显式选定 MetaTube 候选时跳过，尊重人工选择）
            if not explicit_provider and self._aeterna_configured(cfg):
                normalized, aeterna_error = await self._scrape_aeterna_normalized(norm_code, cfg)
                if normalized is not None:
                    meta_source = "aeterna"

            # 2. MetaTube：未配置/未命中 Aeterna 时整条刮削；Aeterna 字段不全时字段合并兜底
            need_metatube = explicit_provider or normalized is None or bool(missing_key_fields(normalized))
            if need_metatube:
                kind, mt_norm, candidates, err_msg, err_kind = await self._fetch_metatube_normalized(
                    norm_code,
                    cfg,
                    mt_client,
                    explicit_provider=explicit_provider,
                    explicit_movie_id=explicit_movie_id,
                )
                if kind == "ready" and mt_norm is not None:
                    if normalized is not None and not explicit_provider:
                        normalized = merge_work_fields(normalized, mt_norm)
                        meta_source = "aeterna+metatube"
                    else:
                        normalized = mt_norm
                        meta_source = "metatube"
                elif normalized is None:
                    # 两边都没拿到：按 MetaTube 结果落失败/多候选（附 Aeterna 错误信息）
                    now = int(time.time())
                    if kind == "ambiguous":
                        status = "ambiguous"
                        cooldown = COOLDOWN_SECONDS_NOT_FOUND
                        message = err_msg
                        rec_error = "命中多个候选，请在待处理队列选定"
                    elif kind == "not_found":
                        status = "failed"
                        cooldown = COOLDOWN_SECONDS_NOT_FOUND
                        message = err_msg
                        rec_error = err_msg
                    else:
                        status = "failed"
                        cooldown = COOLDOWN_SECONDS_ERROR
                        message = err_msg
                        rec_error = err_msg
                    if aeterna_error:
                        message = f"{message}；Aeterna: {aeterna_error}"
                        rec_error = message
                    await self.storage.save_attempt(
                        norm_code,
                        {
                            "norm_code": norm_code,
                            "status": status,
                            "error_kind": err_kind,
                            "error_message": message,
                            "candidates": candidates,
                            "attempted_at": now,
                            "next_retry_at": now + cooldown,
                        },
                    )
                    rec["status"] = status
                    rec["last_error"] = rec_error
                    if persist_item:
                        await self.storage.save_item(mc_library_id, iid, rec)
                    return {"kind": status, "error": rec_error}
                # normalized 已有（Aeterna 命中）而 MetaTube 兜底失败：保留 Aeterna 结果继续

            assert normalized is not None
            existing_work = await self.storage.get_work(work_id)
            work = _merge_work_with_locks(
                existing_work,
                normalized,
                meta_source=meta_source,
                crop_mode=cfg.image_crop_mode,
            )
            work["work_id"] = work_id

            poster_b, fanart_b, ver = await self._fetch_and_cache_images(
                work_id,
                work,
                cfg,
                mt_client,
                bump_version=force and existing_work is not None,
            )
            work["image_version"] = ver
            work["has_poster"] = bool(poster_b) or await self.image_cache.exists(safe_work_id(work_id), "poster", ver)
            work["has_fanart"] = bool(fanart_b) or await self.image_cache.exists(safe_work_id(work_id), "fanart", ver)
            await self._ensure_work_actor_avatars(work, cfg, mt_client)
            await self.storage.save_work(work_id, work)
            await self.storage.delete_attempt(norm_code)

            sw = await self._write_sidecars_and_refresh(
                mc_library_id,
                rec,
                work,
                lib_cfg,
                diag,
                poster_bytes=poster_b,
                fanart_bytes=fanart_b,
                trigger_refresh=trigger_refresh,
            )

            rec["work_id"] = work_id
            rec["status"] = "ready"
            rec["last_error"] = ""
            rec["sidecar_written"] = bool(
                sw["written_nfo"] or sw["written_poster"] or sw["written_fanart"]
            )
            rec["sidecar_skipped_reason"] = sw["skipped_reason"]
            if persist_item:
                await self.storage.save_item(mc_library_id, iid, rec)
            return {
                "kind": "ready",
                "work": work,
                "sidecar_written": rec["sidecar_written"],
                "refreshed": sw["refreshed"],
            }

    # ---- Single-Item Operations ----
    async def rescrape_item(
        self,
        mc_library_id: int,
        mc_item_id: int,
        *,
        manual_code: Optional[str] = None,
        provider: Optional[str] = None,
        movie_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        rec = await self.storage.get_item(mc_library_id, mc_item_id)
        if rec is None:
            # 尝试直接从 MovieClaw 补拉单条
            det = await self.adapter.get_library_item(mc_library_id, mc_item_id)
            if not det:
                raise ValueError(f"条目 ({mc_library_id}/{mc_item_id}) 不存在")
            files_list = det.get("files") or []
            pf = files_list[0] if files_list else {}
            fp = str(pf.get("file_path") or "")
            fn = str(pf.get("file_name") or det.get("title") or "")
            parsed = extract_code(fn, fp)
            rec = {
                "mc_library_id": mc_library_id,
                "mc_item_id": mc_item_id,
                "mc_file_id": pf.get("id"),
                "mc_title": str(det.get("title") or fn),
                "file_path": fp,
                "filename": fn,
                "size_bytes": int(pf.get("size_bytes") or 0),
                "raw_code": parsed.raw_code,
                "norm_code": parsed.norm_code,
                "part_index": parsed.part_index,
                "has_csub": parsed.has_csub,
                "is_uncensored": parsed.is_uncensored,
                "is_cracked": parsed.is_cracked,
                "status": "pending",
                "missing_streak": 0,
                "last_seen_at": int(time.time()),
            }

        if manual_code is not None and manual_code.strip():
            norm = normalize_manual_code(manual_code)
            if not norm:
                raise ValueError("输入的番号格式无效")
            rec["manual_code"] = norm
            rec["norm_code"] = norm

        if not rec.get("norm_code") and not (provider and movie_id):
            raise ValueError("该条目尚无番号，请提供 manual_code 或候选 provider/movie_id")

        cfg = await self.get_settings()
        lib_cfg = await self.storage.get_library_config(mc_library_id) or LibraryBindingConfig(
            mc_library_id=mc_library_id
        ).model_dump()
        mc_lib = await self.adapter.get_library(mc_library_id)
        diag = diagnose_library(mc_lib, sample_file_paths=[str(rec.get("file_path") or "")])

        mt_client, owned_mt = self._make_mt_client(cfg)
        try:
            outcome = await self._scrape_record_with_metatube(
                mc_library_id,
                rec,
                lib_cfg,
                diag,
                cfg,
                mt_client,
                force=True,
                explicit_provider=provider,
                explicit_movie_id=movie_id,
            )
        finally:
            if owned_mt:
                await mt_client.aclose()

        updated_item = await self.storage.get_item(mc_library_id, mc_item_id)
        await self.storage.append_log(
            "info",
            f"单条重刮 ({mc_library_id}/{mc_item_id}, code={rec.get('norm_code')}) → {outcome['kind']}",
            library_id=mc_library_id,
        )
        return {"outcome": outcome, "item": updated_item, "diagnosis": diag.to_dict()}

    async def ignore_item(self, mc_library_id: int, mc_item_id: int) -> Dict[str, Any]:
        rec = await self.storage.get_item(mc_library_id, mc_item_id)
        if not rec:
            raise ValueError("条目不存在")
        rec["status"] = "ignored"
        await self.storage.save_item(mc_library_id, mc_item_id, rec)
        return rec

    async def write_sidecar_for_item(self, mc_library_id: int, mc_item_id: int) -> Dict[str, Any]:
        rec = await self.storage.get_item(mc_library_id, mc_item_id)
        if not rec or not rec.get("work_id"):
            raise ValueError("条目尚未刮削完成，无法写出旁车")
        work = await self.storage.get_work(str(rec["work_id"]))
        if not work:
            raise ValueError("作品元数据不存在")
        mc_lib = await self.adapter.get_library(mc_library_id)
        diag = diagnose_library(mc_lib, sample_file_paths=[str(rec.get("file_path") or "")])
        lib_cfg = await self.storage.get_library_config(mc_library_id) or LibraryBindingConfig(
            mc_library_id=mc_library_id
        ).model_dump()
        sw = await self._write_sidecars_and_refresh(mc_library_id, rec, work, lib_cfg, diag)
        rec["sidecar_written"] = bool(sw["written_nfo"] or sw["written_poster"] or sw["written_fanart"])
        rec["sidecar_skipped_reason"] = sw["skipped_reason"]
        await self.storage.save_item(mc_library_id, mc_item_id, rec)
        return {"sidecar": sw, "diagnosis": diag.to_dict(), "item": rec}

    async def backfill_library_sidecars(self, mc_library_id: int) -> Dict[str, Any]:
        mc_lib = await self.adapter.get_library(mc_library_id)
        items = await self.storage.list_items(mc_library_id)
        sample_paths = [str(it.get("file_path") or "") for it in items.values() if it.get("file_path")]
        diag = diagnose_library(mc_lib, sample_file_paths=sample_paths)
        if not diag.can_write_sidecar:
            return {
                "written": 0,
                "refreshed": 0,
                "skipped_reason": "cloud_no_root",
                "diagnosis": diag.to_dict(),
            }
        lib_cfg = await self.storage.get_library_config(mc_library_id) or LibraryBindingConfig(
            mc_library_id=mc_library_id
        ).model_dump()
        written = 0
        refreshed = 0
        for iid, rec in items.items():
            if rec.get("status") != "ready" or not rec.get("work_id"):
                continue
            work = await self.storage.get_work(str(rec["work_id"]))
            if not work:
                continue
            sw = await self._write_sidecars_and_refresh(
                mc_library_id, rec, work, lib_cfg, diag, trigger_refresh=True
            )
            if sw["written_nfo"] or sw["written_poster"] or sw["written_fanart"]:
                written += 1
                rec["sidecar_written"] = True
                rec["sidecar_skipped_reason"] = ""
                await self.storage.save_item(mc_library_id, iid, rec)
            if sw["refreshed"]:
                refreshed += 1
        await self.storage.append_log(
            "info",
            f"批量补写旁车完成（库 #{mc_library_id}）：写出 {written} 条，触发原生刷新 {refreshed} 条",
            library_id=mc_library_id,
        )
        return {"written": written, "refreshed": refreshed, "diagnosis": diag.to_dict()}

    async def update_work(self, work_id: str, patch: Dict[str, Any]) -> Dict[str, Any]:
        work = await self.storage.get_work(work_id)
        if not work:
            raise ValueError(f"作品 {work_id} 不存在")
        cfg = await self.get_settings()

        editable = (
            "title",
            "orig_title",
            "plot",
            "release_date",
            "year",
            "runtime_min",
            "rating",
            "studio",
            "maker",
            "series",
            "director",
            "genres",
            "actors",
            "locked_fields",
        )
        for k in editable:
            if k in patch and patch[k] is not None:
                work[k] = patch[k]

        crop_changed = False
        if patch.get("crop_mode") and patch["crop_mode"] != work.get("crop_mode"):
            new_crop = str(patch["crop_mode"]).strip().lower()
            if new_crop not in ("right", "center", "left", "none"):
                raise ValueError("crop_mode 仅支持 right / center / left / none")
            work["crop_mode"] = new_crop
            crop_changed = True
            safe_id = safe_work_id(work_id)
            old_ver = int(work.get("image_version") or 1)
            base_fanart = await self.image_cache.read(safe_id, "fanart", old_ver)
            if base_fanart:
                new_ver = old_ver + 1
                new_poster = crop_poster_jpeg(base_fanart, crop_mode=new_crop)
                if new_poster:
                    await self.image_cache.save(safe_id, "poster", new_ver, new_poster)
                    await self.image_cache.save(safe_id, "fanart", new_ver, base_fanart)
                    work["image_version"] = new_ver
                    work["has_poster"] = True
                    work["has_fanart"] = True
            else:
                mt_client, owned_mt = self._make_mt_client(cfg)
                try:
                    p_b, f_b, new_ver = await self._fetch_and_cache_images(
                        work_id,
                        work,
                        cfg,
                        mt_client,
                        crop_mode_override=new_crop,
                        bump_version=True,
                    )
                    work["image_version"] = new_ver
                    work["has_poster"] = bool(p_b)
                    work["has_fanart"] = bool(f_b)
                finally:
                    if owned_mt:
                        await mt_client.aclose()

        work["revision"] = int(work.get("revision") or 1) + 1
        work["updated_at"] = int(time.time())
        await self.storage.save_work(work_id, work)

        # 若改动了标题/简介/裁剪，自动同步关联条目的旁车并刷新 MovieClaw 原生库
        bound_cfgs = await self.storage.list_library_configs()
        for lid, lcfg in bound_cfgs.items():
            items = await self.storage.list_items(lid)
            linked = [it for it in items.values() if it.get("work_id") == work_id]
            if not linked:
                continue
            mc_lib = await self.adapter.get_library(lid)
            diag = diagnose_library(
                mc_lib, sample_file_paths=[str(it.get("file_path") or "") for it in linked]
            )
            if not diag.can_write_sidecar:
                continue
            for it in linked:
                await self._write_sidecars_and_refresh(lid, it, work, lcfg, diag)

        if crop_changed:
            await self.storage.append_log("info", f"已重新裁切作品 {work_id} 海报 ({work['crop_mode']} v{work['image_version']})")
        return work

    async def gap_check(self, mc_library_id: int) -> Dict[str, Any]:
        mc_lib = await self.adapter.get_library(mc_library_id)
        live = await self.adapter.list_library_items(mc_library_id)
        ledger = await self.storage.list_items(mc_library_id)
        sample_paths = [str(it.get("file_path") or "") for it in ledger.values() if it.get("file_path")]
        diag = diagnose_library(mc_lib, sample_file_paths=sample_paths)

        live_ids = {int(r.get("media_item_id") or r.get("id") or 0) for r in live}
        live_ids.discard(0)
        ledger_ids = set(ledger.keys())

        untracked = sorted(live_ids - ledger_ids)
        missing_in_mc = sorted(ledger_ids - live_ids)
        missing_sidecar: List[Dict[str, Any]] = []
        pending_items: List[Dict[str, Any]] = []

        for iid, it in ledger.items():
            st = str(it.get("status") or "")
            if st in ("needs_manual", "ambiguous", "failed"):
                pending_items.append(it)
            elif st == "ready" and diag.can_write_sidecar and it.get("file_path"):
                paths = sidecar_paths_for(str(it["file_path"]))
                has_nfo = await self.adapter.file_exists(paths["nfo"])
                has_poster = await self.adapter.file_exists(paths["poster"])
                if not has_nfo or not has_poster:
                    missing_sidecar.append(
                        {
                            "mc_item_id": iid,
                            "filename": it.get("filename"),
                            "norm_code": it.get("norm_code"),
                            "has_nfo": has_nfo,
                            "has_poster": has_poster,
                        }
                    )

        return {
            "mc_library_id": mc_library_id,
            "diagnosis": diag.to_dict(),
            "live_count": len(live_ids),
            "ledger_count": len(ledger_ids),
            "untracked_ids": untracked,
            "missing_in_mc_ids": missing_in_mc,
            "missing_sidecar": missing_sidecar,
            "pending_count": len(pending_items),
        }

    # ---- Query Views for Web UI (Permanent Hot Cache + O(1) In-Place Patching) ----
    @staticmethod
    def _recount_pending(snapshot: Dict[str, Any]) -> int:
        bound_cfgs = snapshot["bound_cfgs"]
        items_by_lib = snapshot["items_by_lib"]
        return sum(
            it.get("status") in ("needs_manual", "ambiguous", "failed")
            for lid in bound_cfgs
            for it in items_by_lib.get(lid, {}).values()
        )

    def _apply_or_buffer_patch(self, fn: Callable[[Dict[str, Any]], None]) -> None:
        if self._wall_snapshot is not None:
            fn(self._wall_snapshot)
        elif self._loading_patches is not None:
            self._loading_patches.append(fn)

    def _patch_work_in_cache(self, work_id: str, work: Optional[Dict[str, Any]]) -> None:
        wid = str(work_id)
        payload = dict(work) if isinstance(work, dict) else None

        def _apply(snap: Dict[str, Any]) -> None:
            if payload is None:
                snap["works_map"].pop(wid, None)
            else:
                payload["work_id"] = wid
                snap["works_map"][wid] = payload
                # 增量补充新作品演员到内存最终表
                extra = self._build_avatar_lookup_table(
                    {wid: payload}, snap.get("aliases") or {}, snap.get("gfriends_index")
                )
                snap.setdefault("avatar_resolve_map", {}).update(extra)
            snap["views"].clear()

        self._apply_or_buffer_patch(_apply)

    def _patch_items_in_cache(
        self,
        mc_library_id: int,
        items: Sequence[Dict[str, Any]] = (),
        *,
        removed_ids: Sequence[int] = (),
        clear_all: bool = False,
    ) -> None:
        lid = int(mc_library_id)
        copied = [dict(it) for it in items if isinstance(it, dict) and it.get("mc_item_id") is not None]
        del_ids = [int(i) for i in removed_ids]

        def _apply(snap: Dict[str, Any]) -> None:
            bucket = snap["items_by_lib"].setdefault(lid, {})
            if clear_all:
                bucket.clear()
            for iid in del_ids:
                bucket.pop(iid, None)
            for it in copied:
                iid = int(it["mc_item_id"])
                it["mc_library_id"] = lid
                it["mc_item_id"] = iid
                bucket[iid] = it
            snap["pending_count"] = self._recount_pending(snap)
            snap["views"].clear()

        self._apply_or_buffer_patch(_apply)

    def _patch_image_in_cache(self, filename: str, removed: Iterable[str] = ()) -> None:
        fname = str(filename or "").strip()
        old_names = [str(n) for n in removed if n]

        def _apply(snap: Dict[str, Any]) -> None:
            names = snap["cached_image_names"]
            for old in old_names:
                names.discard(old)
            if fname:
                names.add(fname)
            snap["views"].clear()

        self._apply_or_buffer_patch(_apply)

    def _patch_avatar_in_cache(self, actor_key: str) -> None:
        akey = str(actor_key or "").strip()
        if not akey:
            return

        def _apply(snap: Dict[str, Any]) -> None:
            snap["cached_avatar_keys"].add(akey)
            snap["views"].clear()

        self._apply_or_buffer_patch(_apply)

    def _patch_aliases_in_cache(self, aliases: Dict[str, str]) -> None:
        manual = dict(aliases) if aliases else {}

        def _apply(snap: Dict[str, Any]) -> None:
            merged = dict(DEFAULT_ACTOR_ALIASES)
            merged.update(snap.get("remote_aliases") or {})
            merged.update(manual)
            snap["manual_aliases"] = dict(manual)
            snap["aliases"] = merged
            snap["avatar_resolve_map"] = self._build_avatar_lookup_table(
                snap["works_map"], merged, snap.get("gfriends_index")
            )
            snap["views"].clear()

        self._apply_or_buffer_patch(_apply)

    def _patch_lib_cfg_in_cache(self, mc_library_id: int, cfg: Optional[Dict[str, Any]]) -> None:
        lid = int(mc_library_id)
        payload = dict(cfg) if isinstance(cfg, dict) else None
        self._mc_libs_expires = 0.0

        def _apply(snap: Dict[str, Any]) -> None:
            if payload is None:
                snap["bound_cfgs"].pop(lid, None)
            else:
                payload["mc_library_id"] = lid
                snap["bound_cfgs"][lid] = payload
                snap["items_by_lib"].setdefault(lid, {})
            snap["pending_count"] = self._recount_pending(snap)
            snap["views"].clear()

        self._apply_or_buffer_patch(_apply)

    def _patch_settings_in_cache(self, raw: Dict[str, Any]) -> None:
        try:
            self._settings_cache = PluginSettings(**raw)
        except Exception:
            self._settings_cache = PluginSettings()

    def _on_storage_patch(self, kind: str, *args: Any) -> None:
        if kind == "work":
            self._patch_work_in_cache(args[0], args[1])
        elif kind == "items":
            self._patch_items_in_cache(args[0], args[1])
        elif kind == "items_delete":
            self._patch_items_in_cache(args[0], removed_ids=args[1])
        elif kind == "items_clear":
            self._patch_items_in_cache(args[0], clear_all=True)
        elif kind == "aliases":
            self._patch_aliases_in_cache(args[0])
        elif kind == "lib_cfg":
            self._patch_lib_cfg_in_cache(args[0], args[1])
        elif kind == "settings":
            self._patch_settings_in_cache(args[0])

    def invalidate_wall_cache(self) -> None:
        """显式强制清空全部内存快照（仅在手动 ?refresh=true 时调用）。"""
        self._wall_snapshot = None
        self._settings_cache = None
        self._mc_libs_cache = None
        self._mc_libs_expires = 0.0

    async def _get_wall_snapshot(self, *, include_overview: bool = False) -> Dict[str, Any]:
        # 热命中快速路径：常驻内存永不过期，0 次 IPC
        if self._wall_snapshot is not None:
            return self._wall_snapshot
        async with self._wall_lock:
            if self._wall_snapshot is not None:
                return self._wall_snapshot
            self._loading_patches = []
            try:
                if include_overview:
                    # 1 轮全并发冷加载：重型台账 + 概览配置/库列表同轮并行，消除 3 轮串行瀑布
                    (
                        cfgs,
                        works,
                        manual_aliases,
                        images,
                        avatars,
                        cfg,
                        mc_libs,
                    ) = await asyncio.gather(
                        self.storage.list_library_configs(),
                        self.storage.list_works(),
                        self.storage.get_actor_aliases(),
                        self.image_cache.list_cached_names(),
                        self.image_cache.list_cached_avatars(),
                        self.get_settings(),
                        self.adapter.list_video_libraries(),
                    )
                    self._settings_cache = cfg
                    self._mc_libs_cache = list(mc_libs)
                    self._mc_libs_expires = time.monotonic() + OVERVIEW_TTL_SECONDS
                else:
                    cfgs, works, manual_aliases, images, avatars, cfg = await asyncio.gather(
                        self.storage.list_library_configs(),
                        self.storage.list_works(),
                        self.storage.get_actor_aliases(),
                        self.image_cache.list_cached_names(),
                        self.image_cache.list_cached_avatars(),
                        self.get_settings(),
                    )
                # 持锁冷加载仅读本地缓存，三张外部表（别名/标签/Gfriends）均严禁阻塞等待外网
                items, remote_aliases, genre_mapping, gf_idx = await asyncio.gather(
                    self.storage.list_items_multi(cfgs.keys()),
                    self._get_remote_actor_aliases(cfg, allow_network=False),
                    self.get_effective_genre_mapping(cfg, allow_network=False),
                    self._get_gfriends_index(cfg, allow_network=False),
                )
                aliases = dict(DEFAULT_ACTOR_ALIASES)
                aliases.update(remote_aliases)
                aliases.update(manual_aliases)
                avatar_resolve_map = self._build_avatar_lookup_table(works, aliases, gf_idx)
                snapshot: Dict[str, Any] = {
                    "bound_cfgs": cfgs,
                    "works_map": works,
                    "manual_aliases": dict(manual_aliases),
                    "remote_aliases": remote_aliases,
                    "aliases": aliases,
                    "genre_mapping": genre_mapping,
                    "gfriends_index": gf_idx,
                    "avatar_resolve_map": avatar_resolve_map,
                    "cached_image_names": images,
                    "cached_avatar_keys": avatars,
                    "items_by_lib": items,
                    "views": {},
                    "pending_count": 0,
                }
                snapshot["pending_count"] = self._recount_pending(snapshot)
                # 原地重放冷加载期间发生的并发写入，绝不扔掉已加载数据重拉
                for patch_fn in self._loading_patches:
                    patch_fn(snapshot)
                self._wall_snapshot = snapshot
                self._schedule_mapping_refresh(cfg)
                return snapshot
            finally:
                self._loading_patches = None

    def _schedule_mapping_refresh(self, cfg: PluginSettings) -> None:
        """后台非阻塞拉取/刷新三张远程表（别名/标签/Gfriends），完成后原地更新内存快照与最终头像表。"""
        need_actor = bool(cfg.actor_mapping_enabled and cfg.actor_mapping_url)
        need_genre = bool(cfg.genre_mapping_enabled and cfg.genre_mapping_url)
        need_gf = bool(cfg.gfriends_enabled and cfg.gfriends_base_url)
        if not (need_actor or need_genre or need_gf):
            return
        if self._mapping_refresh_task is not None and not self._mapping_refresh_task.done():
            return

        async def _run() -> None:
            try:
                remote_aliases, genre_mapping, gf_idx = await asyncio.gather(
                    self._get_remote_actor_aliases(cfg, allow_network=True),
                    self.get_effective_genre_mapping(cfg, allow_network=True),
                    self._get_gfriends_index(cfg, allow_network=True),
                )
                snap = self._wall_snapshot
                if snap is None:
                    return
                changed = False
                avatar_table_dirty = False
                if remote_aliases != snap.get("remote_aliases"):
                    merged = dict(DEFAULT_ACTOR_ALIASES)
                    merged.update(remote_aliases)
                    merged.update(snap.get("manual_aliases") or {})
                    snap["remote_aliases"] = remote_aliases
                    snap["aliases"] = merged
                    changed = True
                    avatar_table_dirty = True
                if genre_mapping != snap.get("genre_mapping"):
                    snap["genre_mapping"] = genre_mapping
                    changed = True
                if gf_idx is not snap.get("gfriends_index"):
                    snap["gfriends_index"] = gf_idx
                    changed = True
                    avatar_table_dirty = True
                if avatar_table_dirty:
                    snap["avatar_resolve_map"] = self._build_avatar_lookup_table(
                        snap["works_map"], snap["aliases"], snap.get("gfriends_index")
                    )
                if changed:
                    snap["views"].clear()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning("后台刷新远程映射与头像索引失败: %s", exc)

        self._mapping_refresh_task = asyncio.create_task(_run(), name="refresh-mappings")

    async def prewarm_wall_cache(self) -> Dict[str, Any]:
        """插件启动后后台非阻塞预热内存快照与全库视图索引，让首次进页直接命中热内存。"""
        t0 = time.monotonic()
        try:
            snapshot = await self._get_wall_snapshot(include_overview=True)
            view = self._wall_view(snapshot, None)
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            total_works = len(view["cards"])
            self.log.info(
                "海报墙内存缓存预热完成：%d 部作品（总作品记录 %d），耗时 %.1f ms",
                total_works,
                len(snapshot["works_map"]),
                elapsed_ms,
            )
            return {"warmed": True, "works": total_works, "elapsed_ms": round(elapsed_ms, 1)}
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.log.warning("海报墙后台预热失败（首次访问将自动按需加载）: %s", exc)
            return {"warmed": False, "error": str(exc)}

    def _wall_view(self, snapshot: Dict[str, Any], mc_library_id: Optional[int]) -> Dict[str, Any]:
        # Build a sorted index once per requested library, never per filter or page.
        views = snapshot["views"]
        cfgs = snapshot["bound_cfgs"]
        if mc_library_id is not None and mc_library_id not in cfgs:
            return {"cards": [], "details": {}, "facets": {"actors": [], "makers": [], "series": []}}
        if mc_library_id in views:
            return views[mc_library_id]
        target_libs = [mc_library_id] if mc_library_id is not None else sorted(cfgs)
        items_by_lib = snapshot["items_by_lib"]
        works_map = snapshot["works_map"]
        aliases = snapshot["aliases"]
        genre_mapping = snapshot.get("genre_mapping") or {}
        cached_image_names = snapshot["cached_image_names"]
        cached_avatar_keys = snapshot["cached_avatar_keys"]
        avatar_resolve_map = snapshot.get("avatar_resolve_map") or {}

        def _has_local_or_lazy_avatar(ak: str) -> bool:
            if ak in cached_avatar_keys:
                return True
            entry = avatar_resolve_map.get(ak)
            if not entry:
                return False
            if entry.get("gfriends_url") or entry.get("known_thumb"):
                return True
            return any(lk in cached_avatar_keys for lk in (entry.get("alias_keys") or ()))

        # 聚合关联条目（自动合并 CD1/CD2 分卷）
        work_items: Dict[str, List[Dict[str, Any]]] = {}
        for lid in target_libs:
            items = items_by_lib.get(lid, {})
            for it in items.values():
                wid = it.get("work_id")
                if not wid or it.get("status") == "missing":
                    continue
                work_items.setdefault(str(wid), []).append(it)

        facets_actors: Dict[str, int] = {}
        facets_makers: Dict[str, int] = {}
        facets_series: Dict[str, int] = {}
        cards: List[Dict[str, Any]] = []

        for wid, items_list in work_items.items():
            w = works_map.get(wid)
            if not w:
                continue
            items_sorted = sorted(
                items_list,
                key=lambda x: (int(x.get("part_index") or 99), int(x.get("mc_item_id") or 0)),
            )
            has_csub = any(bool(i.get("has_csub")) for i in items_sorted)
            is_uncensored = any(bool(i.get("is_uncensored")) for i in items_sorted)

            norm_actors: List[Dict[str, Any]] = []
            canonical_names: List[str] = []
            for a in w.get("actors") or []:
                raw_name = a.get("name") if isinstance(a, dict) else str(a)
                cname = self._canonical_actor(raw_name, aliases)
                if cname and cname not in canonical_names:
                    canonical_names.append(cname)
                    akey = actor_avatar_key(cname)
                    norm_actors.append(
                        {
                            "name": cname,
                            "raw_name": raw_name,
                            "thumb": a.get("thumb") if isinstance(a, dict) else None,
                            "actor_key": akey,
                            "avatar_url": (
                                f"/api/v1/plugins/{PLUGIN_ID}/actors/{akey}/avatar"
                                if _has_local_or_lazy_avatar(akey)
                                else None
                            ),
                        }
                    )

            maker_name = str(w.get("maker") or w.get("studio") or "").strip()
            series_name = str(w.get("series") or "").strip()

            for cn in canonical_names:
                facets_actors[cn] = facets_actors.get(cn, 0) + 1
            if maker_name:
                facets_makers[maker_name] = facets_makers.get(maker_name, 0) + 1
            if series_name:
                facets_series[series_name] = facets_series.get(series_name, 0) + 1

            ver = int(w.get("image_version") or 1)
            safe_id = safe_work_id(wid)
            has_poster = f"{safe_id}_poster_v{ver}.jpg" in cached_image_names
            has_fanart = f"{safe_id}_fanart_v{ver}.jpg" in cached_image_names

            cards.append(
                {
                    "work_id": wid,
                    "code": w.get("code") or wid,
                    "title": w.get("title") or wid,
                    "orig_title": w.get("orig_title") or "",
                    "plot": w.get("plot") or "",
                    "release_date": w.get("release_date"),
                    "year": w.get("year"),
                    "runtime_min": w.get("runtime_min"),
                    "rating": w.get("rating"),
                    "studio": w.get("studio") or "",
                    "maker": maker_name,
                    "series": series_name,
                    "director": w.get("director") or "",
                    "genres": clean_genres(w.get("genres") or [], genre_mapping),
                    "actors": norm_actors,
                    "meta_source": w.get("meta_source") or "metatube",
                    "crop_mode": w.get("crop_mode") or "right",
                    "locked_fields": w.get("locked_fields") or [],
                    "image_version": ver,
                    "has_poster": has_poster,
                    "has_fanart": has_fanart,
                    "has_csub": has_csub,
                    "is_uncensored": is_uncensored,
                    "part_count": len(items_sorted),
                    "updated_at": w.get("updated_at") or 0,
                    "items": [
                        {
                            "mc_library_id": i.get("mc_library_id"),
                            "mc_item_id": i.get("mc_item_id"),
                            "filename": i.get("filename"),
                            "file_path": i.get("file_path"),
                            "part_index": i.get("part_index"),
                            "has_csub": i.get("has_csub"),
                            "is_uncensored": i.get("is_uncensored"),
                            "sidecar_written": i.get("sidecar_written"),
                            "sidecar_skipped_reason": i.get("sidecar_skipped_reason"),
                        }
                        for i in items_sorted
                    ],
                }
            )

        cards.sort(key=lambda x: (str(x.get("release_date") or ""), int(x.get("updated_at") or 0), x["work_id"]), reverse=True)
        actor_facets = []
        for k, v in sorted(facets_actors.items(), key=lambda kv: (-kv[1], kv[0]))[:40]:
            akey = actor_avatar_key(k)
            actor_facets.append(
                {
                    "name": k,
                    "count": v,
                    "actor_key": akey,
                    "avatar_url": (
                        f"/api/v1/plugins/{PLUGIN_ID}/actors/{akey}/avatar"
                        if _has_local_or_lazy_avatar(akey)
                        else None
                    ),
                }
            )
        rows = []
        for card in cards:
            names = tuple(a["name"] for a in card["actors"])
            search = " ".join([card["code"], card["title"], card["orig_title"], card["maker"],
                               card["series"], *names, *card["genres"]]).casefold()
            rows.append((card, names, search))
        views[mc_library_id] = {
            "cards": rows,
            "details": {card["work_id"]: card for card in cards},
            "facets": {
                "actors": actor_facets,
                "makers": [{"name": k, "count": v} for k, v in sorted(facets_makers.items(), key=lambda kv: (-kv[1], kv[0]))[:30]],
                "series": [{"name": k, "count": v} for k, v in sorted(facets_series.items(), key=lambda kv: (-kv[1], kv[0]))[:30]],
            },
        }

        return views[mc_library_id]

    @staticmethod
    def _compact_card(card: Dict[str, Any]) -> Dict[str, Any]:
        result = {k: card[k] for k in (
            "work_id", "code", "title", "year", "maker", "series", "has_csub",
            "is_uncensored", "part_count", "has_poster", "image_version",
        )}
        result["actors"] = [a["name"] for a in card["actors"][:3]]
        return result

    async def get_wall_works(
        self,
        *,
        mc_library_id: Optional[int] = None,
        q: str = "",
        actor: str = "",
        maker: str = "",
        series: str = "",
        only_csub: bool = False,
        only_uncensored: bool = False,
        offset: int = 0,
        limit: int = 48,
        include_facets: bool = True,
        compact: bool = True,
    ) -> Dict[str, Any]:
        snapshot = await self._get_wall_snapshot()
        view = self._wall_view(snapshot, mc_library_id)
        rows = view["cards"]
        term, actor, maker, series = q.strip().casefold(), actor.strip(), maker.strip(), series.strip()
        if term or actor or maker or series or only_csub or only_uncensored:
            rows = [
                (card, names, search) for card, names, search in rows
                if (not term or term in search) and (not actor or actor in names)
                and (not maker or maker == card["maker"]) and (not series or series == card["series"])
                and (not only_csub or card["has_csub"]) and (not only_uncensored or card["is_uncensored"])
            ]
        offset, limit = max(0, offset), min(200, max(1, limit))
        result = {
            "works": [self._compact_card(c) if compact else deepcopy(c) for c, _, _ in rows[offset:offset+limit]],
            "total": len(rows), "offset": offset, "limit": limit, "has_more": offset + limit < len(rows),
        }
        if include_facets:
            result["facets"] = deepcopy(view["facets"])
        return result

    async def get_work_detail(self, work_id: str) -> Optional[Dict[str, Any]]:
        view = self._wall_view(await self._get_wall_snapshot(), None)
        return deepcopy(view["details"].get(work_id))

    async def get_pending_queue(
        self,
        mc_library_id: Optional[int] = None,
        *,
        bound_cfgs: Optional[Dict[int, Dict[str, Any]]] = None,
        items_by_lib: Optional[Dict[int, Dict[int, Dict[str, Any]]]] = None,
        attempts: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        if bound_cfgs is None or attempts is None:
            f_cfgs, f_attempts = await asyncio.gather(
                self.storage.list_library_configs() if bound_cfgs is None else asyncio.sleep(0, result=bound_cfgs),
                self.storage.list_attempts() if attempts is None else asyncio.sleep(0, result=attempts),
            )
            bound_cfgs, attempts = f_cfgs, f_attempts

        target_libs = [mc_library_id] if mc_library_id is not None else sorted(bound_cfgs.keys())
        if items_by_lib is None:
            items_by_lib = await self.storage.list_items_multi(target_libs)

        pending: List[Dict[str, Any]] = []
        for lid in target_libs:
            items = items_by_lib.get(lid, {})
            for it in items.values():
                if it.get("status") in ("needs_manual", "ambiguous", "failed"):
                    row = dict(it)
                    code = str(it.get("norm_code") or "").upper()
                    att = attempts.get(code) if code else None
                    row["candidates"] = (att or {}).get("candidates") or []
                    row["error_kind"] = (att or {}).get("error_kind") or ""
                    pending.append(row)
        pending.sort(key=lambda x: (str(x.get("status") or ""), int(x.get("mc_item_id") or 0)))
        return pending

    async def get_full_state(self, *, refresh: bool = False) -> Dict[str, Any]:
        if refresh:
            self.invalidate_wall_cache()
        async with self._state_lock:
            if self._wall_snapshot is None:
                snapshot = await self._get_wall_snapshot(include_overview=True)
            else:
                snapshot = self._wall_snapshot
            now = time.monotonic()
            need_settings = self._settings_cache is None
            need_mc_libs = self._mc_libs_cache is None or now >= self._mc_libs_expires
            if need_settings or need_mc_libs:
                fetched_cfg, fetched_libs = await asyncio.gather(
                    self.get_settings() if need_settings else asyncio.sleep(0, result=self._settings_cache),
                    self.adapter.list_video_libraries() if need_mc_libs else asyncio.sleep(0, result=self._mc_libs_cache),
                )
                if need_settings:
                    self._settings_cache = fetched_cfg
                if need_mc_libs:
                    self._mc_libs_cache = list(fetched_libs)
                    self._mc_libs_expires = time.monotonic() + OVERVIEW_TTL_SECONDS

            cfg = self._settings_cache or PluginSettings()
            mc_libs = self._mc_libs_cache or []
            libs = await self.list_libraries_with_diagnosis(
                mc_libs=mc_libs,
                bound_cfgs=snapshot["bound_cfgs"],
                items_by_lib=snapshot["items_by_lib"],
            )
            view = self._wall_view(snapshot, None)
            rows = view["cards"]
            limit = 48
            works_page = [self._compact_card(c) for c, _, _ in rows[:limit]]
            facets = deepcopy(view["facets"])
            pending_count = snapshot["pending_count"]
            works_total = len(rows)
            works_has_more = limit < works_total
        return {
            "plugin_id": PLUGIN_ID,
            "version": VERSION,
            "settings": self.masked_settings(cfg),
            "libraries": libs,
            "works": works_page,
            "facets": facets,
            "pending_count": pending_count,
            "works_total": works_total,
            "works_has_more": works_has_more,
            "avatar_sync": self.get_avatar_sync_status(),
        }

    async def on_library_files_added(self, event: Any, *, debounce_seconds: float = 3.0) -> bool:
        """响应 MovieClaw `LIBRARY_FILES_ADDED` 领域事件：防抖合并后自动增量刮削并推送原生海报。"""
        if isinstance(event, dict):
            lid = int(event.get("library_id") or 0)
            added_files = event.get("files") or ()
        else:
            lid = int(getattr(event, "library_id", 0) or 0)
            added_files = getattr(event, "files", ()) or ()
        if lid <= 0:
            return False

        lib_cfg = await self.storage.get_library_config(lid)
        if lib_cfg is None or not lib_cfg.get("auto_scan_enabled", True):
            return False

        batch_count = len(added_files) if hasattr(added_files, "__len__") else 1
        self._debounce_counts[lid] = self._debounce_counts.get(lid, 0) + max(1, batch_count)

        prev_task = self._debounce_tasks.get(lid)
        if prev_task is not None and not prev_task.done():
            prev_task.cancel()

        async def _debounced_trigger() -> None:
            try:
                if debounce_seconds > 0:
                    await asyncio.sleep(debounce_seconds)
                total_added = self._debounce_counts.pop(lid, batch_count)
                # 触发前再次确认库仍处于绑定且开启自动刮削状态
                fresh_cfg = await self.storage.get_library_config(lid)
                if fresh_cfg is None or not fresh_cfg.get("auto_scan_enabled", True):
                    return
                await self.storage.append_log(
                    "info",
                    f"检测到媒体库 #{lid} 新入账 {total_added} 个文件，已自动触发增量刮削与原生海报同步",
                    library_id=lid,
                )
                await self.enqueue_sync_job(lid, force=False)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                self.log.warning("事件自动触发媒体库 #%s 刮削失败: %s", lid, exc)
                await self.storage.append_log(
                    "error",
                    f"新文件自动刮削触发失败（媒体库 #{lid}）：{exc}",
                    library_id=lid,
                )
            finally:
                if self._debounce_tasks.get(lid) is asyncio.current_task():
                    self._debounce_tasks.pop(lid, None)

        self._debounce_tasks[lid] = asyncio.create_task(
            _debounced_trigger(), name=f"{PLUGIN_ID}:debounce:{lid}"
        )
        return True

    async def scheduled_auto_sync(self) -> Dict[str, Any]:
        bound_cfgs = await self.storage.list_library_configs()
        now = int(time.time())
        ran = 0
        for lid, lcfg in bound_cfgs.items():
            if not lcfg.get("auto_scan_enabled"):
                continue
            interval = max(10, int(lcfg.get("scan_interval_min") or 60)) * 60
            last = int(lcfg.get("last_sync_at") or 0)
            if now - last < interval:
                continue
            try:
                await self.sync_and_scrape_library(lid, force=False)
                ran += 1
            except Exception as exc:
                self.log.warning("定时同步媒体库 #%s 失败: %s", lid, exc)
        return {"ran": ran}
