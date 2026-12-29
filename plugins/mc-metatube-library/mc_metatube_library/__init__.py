"""MovieClaw MetaTube 刮削入库插件入口 (`mc-metatube-library` v0.3.0).

注意：入口模块挂载 FastAPI 路由，按 MovieClaw 规范不使用延迟类型注解，
确保进程外运行时端点参数与返回值类型可直接解析。
"""

import logging
import re
from typing import Any, Dict, List, Optional

import httpx
from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, Field

from .images import PrivateImageCache
from .aeterna import AeternaError
from .mc_adapter import MovieClawAdapter
from .parser import safe_work_id
from .pipeline import JOB_TYPE_SYNC, PLUGIN_ID, VERSION, MetaTubeEngine
from .storage import SplitKeyStorage

logger = logging.getLogger(PLUGIN_ID)


# ---------------------------------------------------------------------------
# Request Bodies
# ---------------------------------------------------------------------------


class SettingsPatchBody(BaseModel):
    metatube_url: Optional[str] = None
    metatube_token: Optional[str] = None
    concurrency: Optional[int] = Field(default=None, ge=1, le=8)
    timeout_seconds: Optional[float] = Field(default=None, ge=3.0, le=120.0)
    max_retries: Optional[int] = Field(default=None, ge=0, le=5)
    jitter_ms: Optional[int] = Field(default=None, ge=0, le=3000)
    proxy: Optional[str] = None
    use_metatube_image_proxy: Optional[bool] = None
    image_crop_mode: Optional[str] = None
    image_crop_ratio: Optional[float] = Field(default=None, ge=0.4, le=1.5)
    image_badge: Optional[str] = None
    image_whitelist: Optional[List[str]] = None
    default_blur_cover: Optional[bool] = None
    fallback_search: Optional[bool] = None
    gfriends_enabled: Optional[bool] = None
    gfriends_base_url: Optional[str] = None
    metatube_avatar_fallback: Optional[bool] = None
    mapping_lang: Optional[str] = None
    mapping_apply_nfo: Optional[bool] = None
    actor_mapping_enabled: Optional[bool] = None
    actor_mapping_url: Optional[str] = None
    genre_mapping_enabled: Optional[bool] = None
    genre_mapping_url: Optional[str] = None
    aeterna_base_url: Optional[str] = None
    aeterna_api_key: Optional[str] = None
    aeterna_page_size: Optional[int] = Field(default=None, ge=1, le=200)


class TestAeternaBody(BaseModel):
    aeterna_base_url: Optional[str] = None
    aeterna_api_key: Optional[str] = None
    timeout_seconds: Optional[float] = None


class TestMetaTubeBody(BaseModel):
    metatube_url: Optional[str] = None
    metatube_token: Optional[str] = None
    proxy: Optional[str] = None
    timeout_seconds: Optional[float] = None


class BindLibraryBody(BaseModel):
    mc_library_id: int
    reuse_local_nfo: Optional[bool] = None
    write_nfo: Optional[bool] = None
    write_artwork: Optional[bool] = None
    skip_scraped: Optional[bool] = None
    auto_scan_enabled: Optional[bool] = None
    scan_interval_min: Optional[int] = Field(default=None, ge=10, le=1440)
    blur_cover: Optional[bool] = None


class UpdateLibraryBody(BaseModel):
    reuse_local_nfo: Optional[bool] = None
    write_nfo: Optional[bool] = None
    write_artwork: Optional[bool] = None
    skip_scraped: Optional[bool] = None
    auto_scan_enabled: Optional[bool] = None
    scan_interval_min: Optional[int] = Field(default=None, ge=10, le=1440)
    blur_cover: Optional[bool] = None


class SyncLibraryBody(BaseModel):
    force: bool = False
    only_retry_failed: bool = False
    async_job: bool = True


class RescrapeItemBody(BaseModel):
    manual_code: Optional[str] = None
    provider: Optional[str] = None
    movie_id: Optional[str] = None


class WorkPatchBody(BaseModel):
    title: Optional[str] = None
    orig_title: Optional[str] = None
    plot: Optional[str] = None
    release_date: Optional[str] = None
    year: Optional[int] = None
    runtime_min: Optional[int] = None
    rating: Optional[float] = None
    studio: Optional[str] = None
    maker: Optional[str] = None
    series: Optional[str] = None
    director: Optional[str] = None
    genres: Optional[List[str]] = None
    actors: Optional[List[Dict[str, Any]]] = None
    locked_fields: Optional[List[str]] = None
    crop_mode: Optional[str] = None


class ActorAliasesBody(BaseModel):
    aliases: Dict[str, str] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# FastAPI Router
# ---------------------------------------------------------------------------


def build_router(engine: MetaTubeEngine) -> APIRouter:
    router = APIRouter()

    @router.get("/state", operation_id=f"plugins.{PLUGIN_ID}.state", summary="获取插件概览与海报墙首屏")
    async def get_state(refresh: bool = False) -> Dict[str, Any]:
        return await engine.get_full_state(refresh=refresh)

    @router.get("/settings", operation_id=f"plugins.{PLUGIN_ID}.settings.get", summary="读取全局配置（凭据脱敏）")
    async def get_settings() -> Dict[str, Any]:
        cfg = await engine.get_settings()
        return engine.masked_settings(cfg)

    @router.put("/settings", operation_id=f"plugins.{PLUGIN_ID}.settings.put", summary="更新全局配置")
    async def put_settings(body: SettingsPatchBody) -> Dict[str, Any]:
        cfg = await engine.update_settings(body.model_dump(exclude_none=True))
        return engine.masked_settings(cfg)

    @router.post("/settings/test-metatube", operation_id=f"plugins.{PLUGIN_ID}.test-metatube", summary="测试 MetaTube Server 连通性与鉴权")
    async def post_test_metatube(body: Optional[TestMetaTubeBody] = None) -> Dict[str, Any]:
        override = body.model_dump(exclude_none=True) if body is not None else None
        return await engine.test_metatube(override)

    @router.get("/aeterna/torrents", operation_id=f"plugins.{PLUGIN_ID}.aeterna.torrents", summary="Aeterna 资源搜索（插件内分页/筛选/排序，磁力展示）")
    async def get_aeterna_torrents(
        keyword: str = "",
        site: str = "",
        only_chinese: bool = False,
        only_uc: bool = False,
        only_uhd: bool = False,
        only_free: bool = False,
        sort: str = "seeders",
        page: int = Query(1, ge=1),
        page_size: Optional[int] = Query(None, ge=1, le=200),
    ) -> Dict[str, Any]:
        try:
            return await engine.search_aeterna(
                keyword=keyword,
                site=site,
                only_chinese=only_chinese,
                only_uc=only_uc,
                only_uhd=only_uhd,
                only_free=only_free,
                sort=sort,
                page=page,
                page_size=page_size,
            )
        except AeternaError as exc:
            status = exc.status_code if exc.status_code in (400, 401, 403, 404, 503) else 502
            raise HTTPException(status, str(exc))

    @router.post("/aeterna/test", operation_id=f"plugins.{PLUGIN_ID}.aeterna.test", summary="测试 Aeterna 连通性与 API Key")
    async def post_test_aeterna(body: Optional[TestAeternaBody] = None) -> Dict[str, Any]:
        return await engine.test_aeterna_connection(body.model_dump(exclude_none=True) if body else None)

    @router.get("/aeterna/image", operation_id=f"plugins.{PLUGIN_ID}.aeterna.image", summary="代理读取 Aeterna 图片（防 SSRF，仅已配置同源）")
    async def get_aeterna_image(src: str = Query(..., min_length=1)) -> Response:
        try:
            content, media_type = await engine.fetch_aeterna_image(src)
        except AeternaError as exc:
            status = exc.status_code if exc.status_code in (400, 401, 403, 404) else 502
            raise HTTPException(status, str(exc))
        return Response(
            content=content,
            media_type=media_type,
            headers={"Cache-Control": "private, max-age=86400"},
        )

    @router.get("/aeterna/poster", operation_id=f"plugins.{PLUGIN_ID}.aeterna.poster", summary="按番号懒加载 Aeterna 海报（资源搜索封面）")
    async def get_aeterna_poster(code: str = Query(..., min_length=1)) -> Response:
        try:
            content, media_type = await engine.fetch_aeterna_poster(code)
        except AeternaError as exc:
            status = exc.status_code if exc.status_code in (400, 401, 403, 404) else 502
            raise HTTPException(status, str(exc))
        return Response(
            content=content,
            media_type=media_type,
            headers={"Cache-Control": "private, max-age=86400"},
        )

    @router.get("/libraries", operation_id=f"plugins.{PLUGIN_ID}.libraries.list", summary="列出 MovieClaw video 媒体库与诊断状态")
    async def get_libraries() -> List[Dict[str, Any]]:
        return await engine.list_libraries_with_diagnosis()

    @router.post("/libraries/bind", operation_id=f"plugins.{PLUGIN_ID}.libraries.bind", summary="绑定一个 MovieClaw video 媒体库")
    async def post_bind_library(body: BindLibraryBody) -> Dict[str, Any]:
        try:
            return await engine.bind_library(body.model_dump(exclude_none=True))
        except ValueError as exc:
            raise HTTPException(400, str(exc))

    @router.put("/libraries/{mc_library_id}", operation_id=f"plugins.{PLUGIN_ID}.libraries.update", summary="更新已绑定媒体库的刮削与旁车策略")
    async def put_library(mc_library_id: int, body: UpdateLibraryBody) -> Dict[str, Any]:
        payload = body.model_dump(exclude_none=True)
        payload["mc_library_id"] = mc_library_id
        try:
            return await engine.bind_library(payload)
        except ValueError as exc:
            raise HTTPException(400, str(exc))

    @router.delete("/libraries/{mc_library_id}", operation_id=f"plugins.{PLUGIN_ID}.libraries.unbind", summary="解绑媒体库")
    async def delete_library(mc_library_id: int) -> Dict[str, Any]:
        return await engine.unbind_library(mc_library_id)

    @router.post("/libraries/sync-all", operation_id=f"plugins.{PLUGIN_ID}.libraries.sync-all", summary="同步并刮削全部已绑定的 video 媒体库")
    async def post_sync_all_libraries(body: Optional[SyncLibraryBody] = None) -> Dict[str, Any]:
        opts = body or SyncLibraryBody()
        return await engine.sync_all_bound_libraries(
            force=opts.force,
            only_retry_failed=opts.only_retry_failed,
            async_job=opts.async_job,
        )

    @router.post("/libraries/{mc_library_id}/sync", operation_id=f"plugins.{PLUGIN_ID}.libraries.sync", summary="同步并并发刮削指定 video 媒体库")
    async def post_sync_library(mc_library_id: int, body: Optional[SyncLibraryBody] = None) -> Dict[str, Any]:
        opts = body or SyncLibraryBody()
        try:
            if opts.async_job:
                return await engine.enqueue_sync_job(
                    mc_library_id,
                    force=opts.force,
                    only_retry_failed=opts.only_retry_failed,
                )
            res = await engine.sync_and_scrape_library(
                mc_library_id,
                force=opts.force,
                only_retry_failed=opts.only_retry_failed,
            )
            return {"queued": False, "result": res}
        except ValueError as exc:
            raise HTTPException(404, str(exc))
        except Exception as exc:
            raise HTTPException(500, str(exc))

    @router.post("/libraries/{mc_library_id}/backfill-sidecars", operation_id=f"plugins.{PLUGIN_ID}.libraries.backfill", summary="为已刮削条目批量补写旁车并刷新原生库")
    async def post_backfill_sidecars(mc_library_id: int) -> Dict[str, Any]:
        return await engine.backfill_library_sidecars(mc_library_id)

    @router.post("/libraries/{mc_library_id}/refresh-native", operation_id=f"plugins.{PLUGIN_ID}.libraries.refresh-native", summary="触发 MovieClaw 整库原生元数据与海报刷新")
    async def post_refresh_native(mc_library_id: int) -> Dict[str, Any]:
        res = await engine.adapter.refresh_library_metadata(mc_library_id)
        await engine.storage.append_log("info", f"已触发 MovieClaw 整库元数据刷新 (库 #{mc_library_id})", library_id=mc_library_id)
        return res

    @router.get("/libraries/{mc_library_id}/gap-check", operation_id=f"plugins.{PLUGIN_ID}.libraries.gap-check", summary="核对 MovieClaw 库条目、台账与旁车差距")
    async def get_gap_check(mc_library_id: int) -> Dict[str, Any]:
        return await engine.gap_check(mc_library_id)

    @router.get("/works", operation_id=f"plugins.{PLUGIN_ID}.works.list", summary="查询私密海报墙作品与筛选分面")
    async def get_works(
        mc_library_id: Optional[int] = None,
        q: str = "",
        actor: str = "",
        maker: str = "",
        series: str = "",
        only_csub: bool = False,
        only_uncensored: bool = False,
        offset: int = Query(0, ge=0),
        limit: int = Query(48, ge=1, le=200),
        include_facets: bool = True,
        compact: bool = True,
    ) -> Dict[str, Any]:
        return await engine.get_wall_works(
            mc_library_id=mc_library_id,
            q=q,
            actor=actor,
            maker=maker,
            series=series,
            only_csub=only_csub,
            only_uncensored=only_uncensored,
            offset=offset, limit=limit, include_facets=include_facets, compact=compact,
        )

    @router.get("/works/{work_id}", operation_id=f"plugins.{PLUGIN_ID}.works.detail", summary="获取作品完整详情与关联条目")
    async def get_work(work_id: str) -> Dict[str, Any]:
        work = await engine.get_work_detail(work_id)
        if work is None:
            raise HTTPException(404, "作品不存在或已解绑")
        return work

    @router.put("/works/{work_id}", operation_id=f"plugins.{PLUGIN_ID}.works.update", summary="编辑作品元数据、锁定字段或切换海报裁切区")
    async def put_work(work_id: str, body: WorkPatchBody) -> Dict[str, Any]:
        try:
            return await engine.update_work(work_id, body.model_dump(exclude_none=True))
        except ValueError as exc:
            raise HTTPException(404, str(exc))

    @router.get("/pending", operation_id=f"plugins.{PLUGIN_ID}.pending.list", summary="获取待处理与失败队列")
    async def get_pending(mc_library_id: Optional[int] = None) -> List[Dict[str, Any]]:
        return await engine.get_pending_queue(mc_library_id=mc_library_id)

    @router.post("/items/{mc_library_id}/{mc_item_id}/rescrape", operation_id=f"plugins.{PLUGIN_ID}.items.rescrape", summary="单条强制重刮、手工补番号或选定候选")
    async def post_rescrape_item(
        mc_library_id: int,
        mc_item_id: int,
        body: Optional[RescrapeItemBody] = None,
    ) -> Dict[str, Any]:
        b = body or RescrapeItemBody()
        try:
            return await engine.rescrape_item(
                mc_library_id,
                mc_item_id,
                manual_code=b.manual_code,
                provider=b.provider,
                movie_id=b.movie_id,
            )
        except ValueError as exc:
            raise HTTPException(400, str(exc))

    @router.post("/items/{mc_library_id}/{mc_item_id}/ignore", operation_id=f"plugins.{PLUGIN_ID}.items.ignore", summary="忽略待处理条目")
    async def post_ignore_item(mc_library_id: int, mc_item_id: int) -> Dict[str, Any]:
        try:
            return await engine.ignore_item(mc_library_id, mc_item_id)
        except ValueError as exc:
            raise HTTPException(404, str(exc))

    @router.post("/items/{mc_library_id}/{mc_item_id}/write-sidecar", operation_id=f"plugins.{PLUGIN_ID}.items.write-sidecar", summary="单条补写旁车并刷新 MovieClaw 原生库")
    async def post_write_item_sidecar(mc_library_id: int, mc_item_id: int) -> Dict[str, Any]:
        try:
            return await engine.write_sidecar_for_item(mc_library_id, mc_item_id)
        except ValueError as exc:
            raise HTTPException(400, str(exc))

    @router.get("/aliases", operation_id=f"plugins.{PLUGIN_ID}.aliases.get", summary="获取女优别名归一表")
    async def get_aliases() -> Dict[str, str]:
        return await engine.get_actor_aliases()

    @router.put("/aliases", operation_id=f"plugins.{PLUGIN_ID}.aliases.put", summary="保存女优别名归一表（自动分片）")
    async def put_aliases(body: ActorAliasesBody) -> Dict[str, Any]:
        return await engine.save_actor_aliases(body.aliases)

    @router.get("/jobs", operation_id=f"plugins.{PLUGIN_ID}.jobs.list", summary="查看近期刮削任务摘要")
    async def get_jobs() -> List[Dict[str, Any]]:
        return await engine.storage.get_jobs()

    @router.get("/logs", operation_id=f"plugins.{PLUGIN_ID}.logs.list", summary="查看运行日志与近期任务记录")
    async def get_logs(include_jobs: bool = True) -> Dict[str, Any]:
        logs = await engine.storage.get_logs()
        if not include_jobs:
            return {"logs": logs}
        return {"logs": logs, "jobs": await engine.storage.get_jobs()}

    @router.get("/images/{work_id}/{kind}", operation_id=f"plugins.{PLUGIN_ID}.images.get", summary="读取插件私有缓存海报或背景图")
    async def get_cached_image(work_id: str, kind: str, v: Optional[int] = None) -> Response:
        if kind not in ("poster", "fanart"):
            raise HTTPException(400, "kind 仅支持 poster 或 fanart")
        work = await engine.storage.get_work(work_id)
        ver = int(v) if v is not None else int((work or {}).get("image_version") or 1)
        data = await engine.image_cache.read(safe_work_id(work_id), kind, ver)
        if not data:
            raise HTTPException(404, "图片缓存不存在")
        return Response(
            content=data,
            media_type="image/jpeg",
            headers={"Cache-Control": "public, max-age=31536000, immutable"},
        )

    @router.get("/actors/{actor_key}/avatar", operation_id=f"plugins.{PLUGIN_ID}.actors.avatar", summary="读取插件私有缓存的演员圆形头像 JPEG（未缓存时按本地索引懒加载落盘）")
    async def get_actor_avatar(actor_key: str) -> Response:
        if not re.fullmatch(r"[A-Za-z0-9_-]{6,64}", actor_key or ""):
            raise HTTPException(400, "非法的 actor_key")
        data = await engine.get_or_fetch_actor_avatar(actor_key)
        if not data:
            raise HTTPException(404, "演员头像缓存不存在")
        return Response(
            content=data,
            media_type="image/jpeg",
            headers={"Cache-Control": "public, max-age=31536000, immutable"},
        )

    @router.get("/actors/sync-status", operation_id=f"plugins.{PLUGIN_ID}.actors.sync-status", summary="查询演员头像后台补拉实时进度")
    async def get_sync_actor_avatars_status() -> Dict[str, Any]:
        return engine.get_avatar_sync_status()

    @router.post("/actors/sync-avatars", operation_id=f"plugins.{PLUGIN_ID}.actors.sync-avatars", summary="为存量已刮演员批量补拉缺失头像（默认后台异步执行，Gfriends + MetaTube 双源）")
    async def post_sync_actor_avatars(
        force: bool = False,
        update_nfo: bool = True,
        async_run: bool = True,
    ) -> Dict[str, Any]:
        return await engine.start_sync_actor_avatars(
            force=force, update_nfo=update_nfo, async_run=async_run
        )

    return router


# ---------------------------------------------------------------------------
# MovieClaw SDK Plugin Registration
# ---------------------------------------------------------------------------

try:
    from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_FILES, PLUGIN_ROUTES
    from movieclaw_scheduler import SCHEDULED_TASKS, TaskDefinition, TriggerType
    from movieclaw_sdk import Context, net, plugin
    from movieclaw_sdk.events import LIBRARY_FILES_ADDED
    from movieclaw_sdk.jobs import JOB_HANDLERS, PLUGIN_JOBS, RegisteredJobHandler
    from movieclaw_sdk.ops import HOST_OPS
except ImportError:  # 离线单元测试环境
    plugin = None  # type: ignore[assignment]
    LIBRARY_FILES_ADDED = None  # type: ignore[assignment]


if plugin is not None:

    @plugin(
        PLUGIN_ID,
        title="MetaTube 影音刮削墙",
        inject=(PLUGIN_DATA, PLUGIN_FILES, HOST_OPS, PLUGIN_ROUTES, PLUGIN_JOBS),
        permissions=(
            "library.list",
            "library.get",
            "library.items.list",
            "library.items.get",
            "library.items.refresh-metadata",
            "library.metadata.refresh-library",
            "library.scan.start",
        ),
        disableable=True,
        reloadable=True,
    )
    async def apply(ctx: Context) -> None:
        store = ctx.use(PLUGIN_DATA).scoped(ctx)
        files = ctx.use(PLUGIN_FILES).scoped(ctx)
        ops = await ctx.use(HOST_OPS).client(ctx)
        routes = ctx.use(PLUGIN_ROUTES)
        jobs = ctx.use(PLUGIN_JOBS).scoped(ctx)

        transport = net.http_transport(PLUGIN_ID)
        http_client = httpx.AsyncClient(transport=transport, timeout=20.0, follow_redirects=True)
        ctx.effect(http_client.aclose)

        storage = SplitKeyStorage(store)
        adapter = MovieClawAdapter(ops, files)
        image_cache = PrivateImageCache(files)
        engine = MetaTubeEngine(
            storage,
            adapter,
            image_cache=image_cache,
            http_client=http_client,
            jobs_client=jobs,
            log=ctx.logger,
        )
        ctx.effect(engine.close)

        ctx.contribute(
            JOB_HANDLERS,
            JOB_TYPE_SYNC,
            RegisteredJobHandler(
                engine.run_sync_job_handler,
                frozenset({1}),
                title="MetaTube 影音库并发刮削",
            ),
        )

        ctx.on(LIBRARY_FILES_ADDED, engine.on_library_files_added, id="files-added")

        async def _scheduled_sync() -> None:
            res = await engine.scheduled_auto_sync()
            if res.get("ran"):
                ctx.logger.info("MetaTube 定时增量同步完成：已同步 %s 个媒体库", res["ran"])

        ctx.contribute(
            SCHEDULED_TASKS,
            "auto-sync",
            TaskDefinition(
                key=f"{ctx.entry_id}.auto-sync",
                title="MetaTube 媒体库自动增量刮削",
                handler=_scheduled_sync,
                default_trigger_type=TriggerType.INTERVAL,
                default_interval_seconds=3600,
                default_enabled=True,
                description="作为实时事件触发的定时兜底：按各已绑定库的自动刮削开关与周期增量拉取新片并同步原生海报",
            ),
        )

        routes.mount(ctx, build_router(engine))
        engine._prewarm_task = ctx.task(engine.prewarm_wall_cache(), name="prewarm")
        ctx.logger.info("%s v%s 已就绪（已启动后台热缓存预热，支持实时事件自动刮削与原生海报同步）", PLUGIN_ID, VERSION)
