"""MovieClaw 115 云盘追更订阅插件 (CloudDrive2 Bearer Token 版, v0.19.0).

零本地挂载、零第三方额外依赖：
- 分库：优先直通 MovieClaw 原生 ``subscriptions.preview-download-routing``，严格按 ``is_default`` 兜底
- 防串片：同名动漫/真人剧四道防线（年份校验、双向特征互斥、share/snap 真实文件名预检、关键词/歧义拦截）
- 兜底：``/deliver`` 三档置信度闸门，歧义/低置信/合集包绝不静默进正式库，落入待确认收件箱
- 搬运：CloudDrive2 gRPC-Web API（串行限速、实盘查重、单季隔离/多季自动分目录、可选洗版替换）
- 入库：MovieClaw HOST_OPS 定向目录扫描（严禁触发全库扫描）
"""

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
from sources import (
    AD_KEYWORDS, SUBTITLE_EXTS, VIDEO_EXTS, Candidate, ShareSnapResult, check_115_share_snap,
    contains_other_season, detect_anime_signal, evaluate_candidate_match,
    extract_candidates_from_text, extract_media_specs, fetch_tg_channel_with_meta,
    format_target_filename, is_ad_or_archive, is_collection_pack, is_special_episode,
    normalize_title_key, parse_raw_title, parse_season_episode, qr_115_finish, qr_115_start,
    qr_115_status, receive_115_share_via_cookie, sanitize_filename, score_media_quality,
    parse_115_share_code, test_tg_proxy_latency, title_matches_resource,
)
from plugin_core.models import (
    PLUGIN_ID, VERSION, BatchBody, EpisodeAction, KEY_SETTINGS, KEY_SUBS_LEGACY, KEY_SUB_INDEX, KEY_TG_CURSORS,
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
        title="115 云盘追更订阅 (CD2)",
        inject=(PLUGIN_DATA, HOST_OPS, PLUGIN_ROUTES, PLUGIN_EVENTS),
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
                    await engine.on_mc_subscription_event("created", payload)

                async def _on_more_episodes(payload: Any) -> None:
                    await engine.on_mc_subscription_event("more_episodes", payload)

                async def _on_dl_started(payload: Any) -> None:
                    await engine.on_mc_subscription_event("download_started", payload)

                async def _on_dl_stuck(payload: Any) -> None:
                    await engine.on_mc_subscription_event("download_stuck", payload)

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
