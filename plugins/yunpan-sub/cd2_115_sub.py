"""MovieClaw 115 云盘追更订阅插件 (CloudDrive2 Bearer Token + 内嵌影音增强三合一版, v0.24.0).

零本地挂载、零第三方额外依赖：
- 分库：优先直通 MovieClaw 原生 ``subscriptions.preview-download-routing``，严格按 ``is_default`` 兜底
- 防串片：同名动漫/真人剧四道防线（年份校验、双向特征互斥、share/snap 真实文件名预检、关键词/歧义拦截）
- 兜底：``/deliver`` 三档置信度闸门，歧义/低置信/合集包绝不静默进正式库，落入待确认收件箱
- 搬运：CloudDrive2 gRPC-Web API（串行限速、实盘查重、单季隔离/多季自动分目录、可选洗版替换）
- 入库：MovieClaw HOST_OPS 定向目录扫描（严禁触发全库扫描）
- 内嵌增强（runtime=inline）：内置「网盘秒传优先 + 跨库让路」与「其他库适配网易爆米花」，停用或卸载自动无痕还原
"""

# Ensure package directory is importable under MovieClaw's inline loader (`_inline` only
# appends `path/vendor` to sys.path) and evict stale submodules when upgraded in-process.
import os as _os
import sys as _sys
from pathlib import Path as _Path

_PLUGIN_ROOT = str(_Path(__file__).resolve().parent)
if _PLUGIN_ROOT not in _sys.path:
    _sys.path.insert(0, _PLUGIN_ROOT)
for _mod_name in list(_sys.modules):
    if _mod_name in ("plugin_core", "providers", "cd2_client", "yunpan_sources", "p115_strm") or _mod_name.startswith(("plugin_core.", "providers.", "p115_strm.")):
        _mod_file = getattr(_sys.modules.get(_mod_name), "__file__", None) or ""
        if _mod_file and "yunpan-sub" in _mod_file and not _os.path.abspath(_mod_file).startswith(_os.path.abspath(_PLUGIN_ROOT)):
            _sys.modules.pop(_mod_name, None)

# Keep historical imports available to MovieClaw and existing integrations.
import asyncio
import hashlib
import json
import logging
import posixpath
import re
import time
import uuid
import httpx
from html import escape
from typing import Annotated, Literal, Any, Dict, List, Optional
from contextlib import asynccontextmanager
from dataclasses import asdict
from urllib.parse import urlparse
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field
from providers import (
    Client, ProviderError, NAMES, SECRETS, Nullbr, ResourceHit, aggregate, safe_error, endpoint,
)
from providers.re0 import Re0, budget
from cd2_client import (
    CONFLICT_OVERWRITE, CONFLICT_SKIP, CD2File, OFFLINE_ERROR, OFFLINE_FINISHED, CD2Client, CD2Error,
    normalize_cd2_path, validate_safe_delete_path,
)
from yunpan_sources import (
    AD_KEYWORDS, SUBTITLE_EXTS, VIDEO_EXTS, Candidate, ShareSnapResult, check_115_share_snap,
    contains_other_season, detect_anime_signal, evaluate_candidate_match,
    extract_candidates_from_text, extract_media_specs, fetch_tg_channel_with_meta,
    format_target_filename, is_ad_or_archive, is_collection_pack, is_special_episode,
    normalize_title_key, parse_raw_title, parse_season_episode, qr_115_finish, qr_115_start,
    qr_115_status, receive_115_share_via_cookie, sanitize_filename, score_media_quality,
    parse_115_share_code, test_tg_proxy_latency, title_matches_resource,
)
from plugin_core.models import (
    AutoTidyConfig, ManualTidyArchiveBody, TidyCategoryRule, KEY_AUTO_TIDY_CONFIG, KEY_AUTO_TIDY_LOG, KEY_AUTO_TIDY_SHA1,
    PLUGIN_ID, VERSION, PLUGIN_VERSION, BatchBody, EpisodeAction, KEY_SETTINGS, KEY_SUBS_LEGACY, KEY_SUB_INDEX, KEY_TG_CURSORS,
    KEY_TG_CACHE_LEGACY, KEY_TG_CACHE, KEY_TG_CACHE_INDEX, KEY_TG_META, KEY_TG_CHANNEL_META,
    KEY_PENDING_INBOX, KEY_LAST_POLL, KEY_MC_BRIDGE, TG_TITLE_TTL_SECONDS, SNAPSHOT_COOLDOWN_SECONDS,
    RE0_MAX_RESOLVES_PER_CHECK, DEFAULT_TG_CHANNELS, DEFAULT_TG_CHANNEL_NAMES, logger, _sub_key,
    _tg_ch_key, _is_anime_from_genres, ProviderName, UnlockMode, CleanupMode, MCBridgeScope, PluginSettings,
    OAuthStart, ResourceSlug, PendingClear, UnlockBody, SettingsUpdateBody, SearchTitleBody,
    PreviewRouteBody, CreateSubBody, UpdateSubBody, QrStartBody, DeliverBody, InboxConfirmBody,
    MCBridgeSyncBody, MCBridgeActionBody, MCBridgeBatchBody,
    _trim_json_list, _trim_tg_cache, _clean_str_list,
)
from plugin_core.routing import (
    parse_root_map, map_mc_to_cd2_path_ex, map_mc_to_cd2_path, build_entry_dir_name, _same_115_mount,
)
from plugin_core.routes import SafeRoute, build_router
from plugin_core.engine import SubEngine as _SubEngine


class SubEngine(_SubEngine):
    @staticmethod
    def _share_snap(*args, **kwargs):
        """Keep the original entry module's replaceable snapshot function."""
        return check_115_share_snap(*args, **kwargs)


# ---------------------------------------------------------------------------
# MovieClaw SDK Plugin Registration
# ---------------------------------------------------------------------------

try:
    from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_FILES, PLUGIN_ROUTES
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
        title="媒体中心",
        inject=(PLUGIN_DATA, HOST_OPS, PLUGIN_ROUTES, PLUGIN_EVENTS, PLUGIN_FILES),
        reloadable=True,
        disableable=True,
        permissions=(
            "search.titles",
            "discover.get-title-details",
            "subscriptions.preview-download-routing",
            "subscriptions.list",
            "subscriptions.get",
            "subscriptions.set-tracking-state",
            "subscriptions.list-active-downloads",
            "subscriptions.search-missing-resources",
            "dl.resolve-target",
            "library.list",
            "library.scan.start",
        ),
    )
    async def apply(ctx: Context) -> None:
        store = ctx.use(PLUGIN_DATA).scoped(ctx)
        files = ctx.use(PLUGIN_FILES).scoped(ctx)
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

        # Apply built-in inline enhancements (rapid-first upload + Jellyfin video-as-movie)
        # and guarantee exact host restoration on disable/reload/uninstall.
        await engine.enhancements.startup()
        ctx.effect(engine.enhancements.shutdown, label="restore-cd2-inline-enhancements")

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

        tidy_cfg = await engine.get_auto_tidy_config()
        if tidy_cfg.enabled:
            engine._tidy_host_scheduled = True
            ctx.contribute(
                SCHEDULED_TASKS,
                "auto_tidy",
                TaskDefinition(
                    key=f"{ctx.entry_id}.auto_tidy",
                    title="115 云端自动整理",
                    handler=engine.auto_tidy_tick,
                    default_trigger_type=TriggerType.INTERVAL,
                    default_interval_seconds=300,
                ),
            )
        ctx.effect(engine.stop_auto_tidy_loop, label="stop-auto-tidy-fallback")

        routes.mount(ctx, build_router(engine))

        from p115_strm import setup_p115_strm
        p115_ctx = await setup_p115_strm(
            ctx,
            store,
            ops,
            files,
            routes,
            plugin_id=PLUGIN_ID,
            legacy_compat_id="p115-library",
        )

        engine.set_strm_archive_hook(p115_ctx['life'].trigger_event_sync)
        engine.set_strm_cookie_getter(lambda: p115_ctx['cfg'].cookie.get_secret_value())

        # Subscribe to MovieClaw native subscription domain events (Scheme A: official SDK events).
        try:
            from movieclaw_sdk.events import (
                SUBSCRIPTION_CREATED,
                SUBSCRIPTION_DELETED,
                SUBSCRIPTION_DOWNLOAD_STARTED,
                SUBSCRIPTION_DOWNLOAD_STUCK,
                SUBSCRIPTION_FULFILLED,
                SUBSCRIPTION_MORE_EPISODES,
            )
            if callable(getattr(ctx, "on", None)):
                async def _on_created(payload: Any) -> None:
                    engine.dispatch_mc_event_background("created", payload)

                async def _on_more_episodes(payload: Any) -> None:
                    engine.dispatch_mc_event_background("more_episodes", payload)

                async def _on_dl_started(payload: Any) -> None:
                    await engine.on_mc_subscription_event("download_started", payload)

                async def _on_dl_stuck(payload: Any) -> None:
                    engine.dispatch_mc_event_background("download_stuck", payload)

                async def _on_deleted(payload: Any) -> None:
                    await engine.on_mc_subscription_event("deleted", payload)

                async def _on_fulfilled(payload: Any) -> None:
                    await engine.on_mc_subscription_event("fulfilled", payload)

                ctx.on(SUBSCRIPTION_CREATED, _on_created, id=f"{PLUGIN_ID}.mc_sub_created")
                ctx.on(SUBSCRIPTION_MORE_EPISODES, _on_more_episodes, id=f"{PLUGIN_ID}.mc_sub_more_eps")
                ctx.on(SUBSCRIPTION_DOWNLOAD_STARTED, _on_dl_started, id=f"{PLUGIN_ID}.mc_sub_dl_started")
                ctx.on(SUBSCRIPTION_DOWNLOAD_STUCK, _on_dl_stuck, id=f"{PLUGIN_ID}.mc_sub_dl_stuck")
                ctx.on(SUBSCRIPTION_DELETED, _on_deleted, id=f"{PLUGIN_ID}.mc_sub_deleted")
                ctx.on(SUBSCRIPTION_FULFILLED, _on_fulfilled, id=f"{PLUGIN_ID}.mc_sub_fulfilled")
        except Exception as exc:
            ctx.logger.warning("注册 MC 订阅事件监听跳过（将自动降级为定时轮询）: %s", exc)

        ctx.logger.info("%s v%s 已就绪（CD2 gRPC-Web + MovieClaw 原生分库与智能分流模式）", PLUGIN_ID, VERSION)
