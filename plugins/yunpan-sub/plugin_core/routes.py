"""Authenticated FastAPI endpoints."""
import datetime
import json
import time
import uuid
import httpx
from html import escape
from typing import Optional
from contextlib import asynccontextmanager
from urllib.parse import urlparse
from fastapi.responses import JSONResponse
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from providers import Client, SECRETS, Nullbr, ResourceHit, safe_error
from providers.re0 import Re0, budget
from cd2_client import CD2Error
from yunpan_sources import (
    extract_candidates_from_text, qr_115_finish, qr_115_start, qr_115_status, test_tg_proxy_latency,
)
from .models import (
    PLUGIN_ID, VERSION, PublicError, AutoTidyConfig, ManualTidyArchiveBody, BatchBody, EpisodeAction, KEY_TG_CHANNEL_META, KEY_LAST_POLL, OAuthStart,
    ResourceSlug, PendingClear, UnlockBody, SettingsUpdateBody, SearchTitleBody, PreviewRouteBody,
    CreateSubBody, UpdateSubBody, QrStartBody, DeliverBody, InboxConfirmBody, _clean_str_list,
    MCBridgeSyncBody, MCBridgeActionBody, MCBridgeBatchBody, EnhancementToggleBody,
)
from .engine import SubEngine
from .episodes import episode_matrix, targeted
from .diagnostics import subscription_view, message, diagnose

try:
    from movieclaw_api.exceptions import AppException as _HostAppException
except Exception:  # Standalone tests and hosts without this optional module.
    _HostAppException = ()


class SafeRoute(APIRoute):
    """FastAPI validation details otherwise include the submitted input."""
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def dispatch(request):
            try:
                return await handler(request)
            except RequestValidationError:
                status, detail = 422, "参数类型或范围不正确，请核对输入"
            except PublicError as exc:
                status, detail = exc.status_code, exc.detail
            except HTTPException as exc:
                status, detail = exc.status_code, message(exc.detail)
            except _HostAppException:
                # Inline dependencies run inside this handler. Preserve native auth responses.
                raise
            except Exception as exc:
                status, detail = 502, message(exc)
            return JSONResponse({"detail": detail, "diagnostic": diagnose(detail)}, status_code=status,
                                headers={"Cache-Control": "no-store"})
        return dispatch


def _public_inbox_item(item: dict) -> dict:
    return dict(item, raw_text="", password="***" if item.get("password") else "")


def build_router(engine: SubEngine) -> APIRouter:
    router = APIRouter(route_class=SafeRoute)

    @router.get("/auto-tidy/config", operation_id=f"plugins.{PLUGIN_ID}.tidy.config")
    async def tidy_config():
        return await engine.get_auto_tidy_config()

    @router.put("/auto-tidy/config", operation_id=f"plugins.{PLUGIN_ID}.tidy.save")
    async def tidy_save(body: AutoTidyConfig):
        return await engine.save_auto_tidy_config(body)

    @router.get("/auto-tidy/status", operation_id=f"plugins.{PLUGIN_ID}.tidy.status")
    async def tidy_status():
        return await engine.auto_tidy_status()

    @router.post("/auto-tidy/reset-sha1", operation_id=f"plugins.{PLUGIN_ID}.tidy.reset_sha1")
    async def tidy_reset_sha1():
        return await engine.reset_auto_tidy_sha1()

    @router.post("/auto-tidy/dry-run", operation_id=f"plugins.{PLUGIN_ID}.tidy.preview")
    async def tidy_preview(response: Response):
        response.headers["Cache-Control"] = "no-store"
        return await engine.run_auto_tidy()

    @router.post("/auto-tidy/run", operation_id=f"plugins.{PLUGIN_ID}.tidy.run")
    async def tidy_run(response: Response):
        response.headers["Cache-Control"] = "no-store"
        return await engine.run_auto_tidy(False)

    @router.post("/auto-tidy/manual-archive", operation_id=f"plugins.{PLUGIN_ID}.tidy.manual_archive")
    async def tidy_manual_archive(body: ManualTidyArchiveBody, response: Response):
        response.headers["Cache-Control"] = "no-store"
        return await engine.manual_archive_tidy_item(body)

    @router.get("/health-matrix", operation_id=f"plugins.{PLUGIN_ID}.health")
    async def health_matrix():
        return await engine.health_matrix()

    @router.post("/health-matrix/reset", operation_id=f"plugins.{PLUGIN_ID}.reset_circuit")
    async def reset_circuit(request: Request, provider: str = ""):
        user = getattr(request.state, "user", None) or request.scope.get("user")
        admin = user.get("is_admin") if isinstance(user, dict) else getattr(user, "is_admin", None)
        if admin is not True:
            raise PublicError(403, "需要 MovieClaw 管理员身份才能恢复片源")
        if provider and provider not in engine.circuits:
            raise PublicError(422, "未知片源")
        targets = [provider] if provider else engine.circuits
        for name in targets:
            engine.circuits[name].reset()
        return {"ok": True, "providers": list(targets)}

    @router.post("/dry-run-preview", operation_id=f"plugins.{PLUGIN_ID}.preview")
    async def preview(body: CreateSubBody):
        return await engine.dry_run(body.model_dump())

    @router.post("/subscriptions/{sub_id}/dry-run", operation_id=f"plugins.{PLUGIN_ID}.dry_run")
    async def dry_run(sub_id: str, body: Optional[EpisodeAction] = None):
        return await engine.dry_run(targeted(await engine.read_sub(sub_id), body))

    @router.get("/subscriptions/{sub_id}/episodes", operation_id=f"plugins.{PLUGIN_ID}.subs.episodes")
    async def episodes(sub_id: str):
        sub = await engine.read_sub(sub_id)
        return episode_matrix(sub, await engine.list_pending_inbox(), await engine.get_settings())

    @router.post("/subscriptions/batch", operation_id=f"plugins.{PLUGIN_ID}.subs.batch")
    async def batch(body: BatchBody):
        return await engine.batch(body)

    @router.get("/activity", operation_id=f"plugins.{PLUGIN_ID}.activity")
    async def activity(sub_id: str = "", kind: str = "", level: str = "", limit: int = 120):
        rows = await engine.activity.read(sub_id=sub_id, kind=kind, level=level, limit=max(1, min(120, limit)))
        return {"items": rows, "total": len(rows)}

    @router.get("/state", operation_id=f"plugins.{PLUGIN_ID}.state", summary="获取订阅看板、待确认收件箱与配置摘要")
    async def get_state():
        settings = await engine.get_settings()
        subs = await engine.list_subs(readonly=True)
        inbox = await engine.list_pending_inbox()
        last_poll = await engine.store.get(KEY_LAST_POLL, default=None)
        if last_poll and last_poll.get('errors'):
            last_poll = dict(last_poll, errors=[dict(sub_id=e.get('sub_id'), title=e.get('title', ''),
                error=message(e.get('error')), diagnostic=diagnose(e.get('error'))) for e in last_poll['errors']])
        ch_meta = await engine.store.get(KEY_TG_CHANNEL_META, default={}) or {}
        ch_meta = {ch: dict(row, error=message(row['error']) if row.get('error') else '')
                   for ch, row in ch_meta.items() if isinstance(row, dict)}
        libraries_error = ""
        try:
            libs = await engine._list_mc_libraries()
        except Exception:
            libs = []
            libraries_error = "无法读取 MovieClaw 媒体库，请刷新后重试"
        proxy_bundle = await engine.store.get("re0_proxy", default={}) or {}
        proxy_days_left = None
        if isinstance(proxy_bundle, dict) and proxy_bundle.get("refresh_expires_at"):
            try:
                dt = datetime.datetime.fromisoformat(str(proxy_bundle["refresh_expires_at"]).replace("Z", "+00:00"))
                proxy_days_left = max(0, int((dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds() // 86400))
            except Exception:
                proxy_days_left = None
        return {
            "libraries_available": bool(libs),
            "libraries_error": libraries_error or ("" if libs else "暂无可用媒体库，请检查 MovieClaw 媒体库并刷新"),
            "version": VERSION,
            "reuse_strm_cookie": settings.reuse_strm_cookie,
            "strm_cookie_available": engine.strm_cookie_available(),
            "recent_activity": await engine.activity.read(limit=20),
            "activity_stats": await engine.activity.stats(),
            "enabled_providers": settings.enabled_providers,
            "re0_auth_mode": settings.re0_auth_mode,
            "re0_proxy_days_left": proxy_days_left,
            "mc_bridge_enabled": settings.mc_bridge_enabled,
            "re0_unlock_mode": settings.re0_unlock_mode,
            "re0_today_used": (await budget(engine.store))["used"],
            "re0_daily_points_budget": settings.re0_daily_points_budget,
            "configured": bool(settings.cd2_endpoint and settings.cd2_token),
            "tg_channels": settings.tg_channels or [],
            "tg_channel_aliases": settings.tg_channel_aliases or {},
            "tg_channel_meta": ch_meta,
            "default_best_version": settings.default_best_version,
            "filter_specials": settings.filter_specials,
            "poll_interval_minutes": settings.poll_interval_minutes,
            "subscriptions": [dict(subscription_view(sub), episode_summary=episode_matrix(
                sub, inbox, settings, summary_only=True)) for sub in subs],
            "pending_inbox": [_public_inbox_item(item) for item in inbox],
            "libraries": [
                {
                    "id": lb.get("id"),
                    "name": lb.get("name"),
                    "kind": lb.get("kind"),
                    "is_default": bool(lb.get("is_default")),
                    "has_rules": bool(lb.get("match_rules")),
                    "primary_root": (
                        str(lb.get("primary_root")).rstrip("/")
                        if isinstance(lb.get("primary_root"), str)
                        and str(lb.get("primary_root")).startswith("/")
                        and ".." not in str(lb.get("primary_root")).split("/")
                        else ""
                    ),
                    "root_paths": list(dict.fromkeys(
                        str(p).rstrip("/")
                        for p in ([lb.get("primary_root")] + list(lb.get("root_paths") or []))
                        if isinstance(p, str) and p.startswith("/") and ".." not in p.split("/") and p.rstrip("/")
                    )),
                }
                for lb in libs
            ],
            "last_poll": last_poll,
        }

    @router.get("/settings", operation_id=f"plugins.{PLUGIN_ID}.settings.get", summary="获取插件配置（脱敏）")
    async def get_settings():
        s = await engine.get_settings()
        data = s.model_dump()
        for key in SECRETS:
            data[key] = "***" if await engine.store.get(key, default="") else ""
        data["re0_today_used"] = (await budget(engine.store))["used"]
        data["re0_mp_saved"] = bool(await engine.store.get("re0_mp", default={}))
        proxy_bundle = await engine.store.get("re0_proxy", default={}) or {}
        proxy_exp = str(proxy_bundle.get("refresh_expires_at") or "") if isinstance(proxy_bundle, dict) else ""
        proxy_days_left = None
        if proxy_exp:
            try:
                dt = datetime.datetime.fromisoformat(proxy_exp.replace("Z", "+00:00"))
                proxy_days_left = max(0, int((dt - datetime.datetime.now(datetime.timezone.utc)).total_seconds() // 86400))
            except Exception:
                proxy_days_left = None
        data["re0_proxy_saved"] = bool(isinstance(proxy_bundle, dict)
                                       and proxy_bundle.get("userid")
                                       and proxy_bundle.get("proxy_user_key"))
        data["re0_proxy_expires_at"] = proxy_exp
        data["re0_proxy_days_left"] = proxy_days_left
        ck = await Re0(engine, None, s).checkin_state()
        data["re0_checkin_today"] = bool(ck.get("checked_today"))
        data["re0_checkin_points_today"] = int(ck.get("gained_points") or 0)
        data["re0_authorized"] = (data["re0_mp_saved"] if s.re0_auth_mode == "mp" else
                                  data["re0_proxy_saved"] if s.re0_auth_mode == "proxy" else
                                  bool(data["re0_app_secret"] and data["re0_access_token"]))
        data["re0_proxy_secret"] = "***" if s.re0_proxy_secret else ""
        data["cd2_token"] = "***" if s.cd2_token else ""
        data["strm_cookie_available"] = engine.strm_cookie_available()
        data["cookie_115"] = "***" if s.cookie_115 else ""
        data["pansou_password"] = "***" if s.pansou_password else ""
        return data

    @router.put("/settings", operation_id=f"plugins.{PLUGIN_ID}.settings.put", summary="保存插件配置")
    async def put_settings(body: SettingsUpdateBody, request: Request):
        s = await engine.save_settings(body, request=request)
        return {"ok": True, "configured": bool(s.cd2_endpoint and s.cd2_token),
                "reuse_strm_cookie": s.reuse_strm_cookie, "strm_cookie_available": engine.strm_cookie_available()}

    # Mounted only on MovieClaw's authenticated plugin router. No public unlock route.
    @asynccontextmanager
    async def provider(cls=Re0):
        http, own = await engine._http()
        try:
            yield cls(engine, http, await engine.get_settings())
        except HTTPException:
            raise
        except Exception as exc:
            raise PublicError(400, safe_error(exc)) from None
        finally:
            if own:
                await http.aclose()

    @router.post("/providers/re0/profile", operation_id=f"plugins.{PLUGIN_ID}.re0_profile")
    async def re0_profile(request: Request):
        # Parse manually so FastAPI validation errors never echo credential input.
        if request.headers.get("content-type", "").split(";")[0].strip() != "application/json":
            raise PublicError(415, "需要 JSON 格式")
        async with provider() as p:
            raw = await request.body()
            if len(raw) > 32768:
                raise PublicError(413, "请仅提交影巢授权字段")
            await p.select_profile(json.loads(raw))
            return {"ok": True}

    @router.post("/settings/test-re0", operation_id=f"plugins.{PLUGIN_ID}.test_re0")
    async def test_re0():
        async with provider() as p:
            await p.probe()
            return {"ok": True}

    @router.get("/providers/re0/account", operation_id=f"plugins.{PLUGIN_ID}.re0_account", summary="获取影巢代理账号只读状态（脱敏）")
    async def re0_account(refresh: bool = False):
        async with provider() as p:
            return await p.proxy_account_status(force=refresh)

    @router.post("/providers/re0/checkin", operation_id=f"plugins.{PLUGIN_ID}.re0_checkin", summary="立即执行影巢每日签到")
    async def re0_checkin():
        async with provider() as p:
            res = await p.checkin(manual=True)
        if res.get("checked_in"):
            await engine.activity.record("re0_checkin", level="info")
        return res

    @router.post("/settings/test-nullbr", operation_id=f"plugins.{PLUGIN_ID}.test_nullbr")
    async def test_nullbr():
        async with provider(Nullbr) as p:
            await p.search(dict(kind="movie", tmdb_id=550, test=True))
            return {"ok": True}

    @router.post("/providers/re0/oauth/start", operation_id=f"plugins.{PLUGIN_ID}.oauth_start")
    async def oauth_start(body: OAuthStart):
        async with provider() as p:
            return {"url": await p.start(body.callback, body.return_path)}

    @router.post("/providers/re0/oauth/stop", operation_id=f"plugins.{PLUGIN_ID}.oauth_stop")
    async def oauth_stop():
        async with provider() as p:
            await p.stop()
            return {"ok": True}

    @router.get("/providers/re0/oauth/callback", operation_id=f"plugins.{PLUGIN_ID}.oauth_callback")
    async def oauth_callback(request: Request, state: str = "", code: str = "", error: str = ""):
        path, status = "/", 200
        try:
            async with provider() as p:
                path, granted = await p.callback(state, code, error, params=dict(request.query_params))
            message = "授权成功" if granted else "授权未完成，您可以返回设置重新授权。"
        except HTTPException as exc:
            status, message = 400, f"授权未完成（{exc.detail}），请从插件设置重新发起授权。"
        html = (f'<meta charset="utf-8"><title>RE0 授权</title><p>{message}</p>'
                f'<a href="{escape(path, quote=True)}#cfg">返回插件设置</a>')
        return Response(html, status_code=status, media_type="text/html", headers={
            "Cache-Control": "no-store", "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "default-src 'none'; base-uri 'none'"})

    @router.post("/providers/re0/resolve", operation_id=f"plugins.{PLUGIN_ID}.resolve")
    async def resolve_free(body: ResourceSlug):
        async with provider() as p:
            hit = await p.resolve(ResourceHit("115", "", slug=body.slug))
            return dict(url=hit.url, password=hit.password, fee=hit.fee, points=hit.points)

    @router.post("/providers/re0/pending/clear", operation_id=f"plugins.{PLUGIN_ID}.clear_pending")
    async def clear_pending(body: PendingClear):
        async with provider() as p:
            await p.clear_pending(body.slug)
            return {"ok": True}

    @router.post("/providers/re0/unlock", operation_id=f"plugins.{PLUGIN_ID}.unlock")
    async def manual_unlock(body: UnlockBody):
        async with provider() as p:
            mode = p.cfg.re0_unlock_mode
            if mode not in ("manual_confirm", "auto_unlock_with_budget"):
                raise PublicError(403, "当前为仅免费模式，请先在数据源切到「逐条手动确认」或「缺集时按预算自动解锁」")
            hit = ResourceHit("115", "", slug=body.slug, points=body.points)
            await p.unlock(hit, mode)
            return dict(url=hit.url, password=hit.password, fee=hit.fee)

    @router.post("/settings/test-cd2", operation_id=f"plugins.{PLUGIN_ID}.settings.test_cd2", summary="测试 CD2 连接")
    async def test_cd2():
        s = await engine.get_settings()
        if not s.cd2_endpoint or not s.cd2_token:
            raise PublicError(400, "请先填写 CloudDrive2 地址与 API Token")
        cd2 = engine._make_cd2(s)
        try:
            info = await cd2.get_system_info()
            staging_exists = await cd2.find_file_by_path(s.staging_root) is not None
            return {
                "ok": True,
                "is_login": info.is_login,
                "user_name": info.user_name,
                "system_ready": info.system_ready,
                "staging_exists": staging_exists,
            }
        except CD2Error as exc:
            raise PublicError(502, safe_error(exc)) from None
        finally:
            await cd2.close()

    @router.post("/settings/test-tg", operation_id=f"plugins.{PLUGIN_ID}.settings.test_tg", summary="测试 TG 公开频道连通性与延迟")
    async def test_tg():
        cfg = await engine.get_settings()
        test_ch = (cfg.tg_channels[0] if cfg.tg_channels else "telegram")
        own_client = False
        try:
            client, own_client = await engine._tg_client(cfg)
            return await test_tg_proxy_latency(
                Client(engine, client, cfg), channel=test_ch, using_proxy=bool(cfg.tg_proxy.strip())
            )
        except Exception as exc:
            raise PublicError(502, safe_error(exc)) from None
        finally:
            if own_client:
                await client.aclose()

    @router.post("/115/qr/start", operation_id=f"plugins.{PLUGIN_ID}.qr.start", summary="获取 115 App 扫码登录二维码")
    async def qr_start(body: QrStartBody):
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True, trust_env=False) as client:
            try:
                sess = await qr_115_start(client, app=body.app)
            except Exception as exc:
                raise PublicError(502, safe_error(exc)) from None
        sid = "qr_" + uuid.uuid4().hex[:10]
        if len(engine._qr_sessions) >= 10:
            engine._qr_sessions.pop(next(iter(engine._qr_sessions)))
        engine._qr_sessions[sid] = sess
        return {"session_id": sid, "app": sess["app"], "png_data_url": sess["png_data_url"]}

    @router.get("/115/qr/poll", operation_id=f"plugins.{PLUGIN_ID}.qr.poll", summary="轮询 115 扫码状态并自动保存 Cookie")
    async def qr_poll(session_id: str):
        sess = engine._qr_sessions.get(session_id)
        if not sess:
            raise PublicError(404, "二维码会话不存在或已过期")
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True, trust_env=False) as client:
            try:
                st = await qr_115_status(client, sess["uid"], sess.get("time"), sess.get("sign"))
                if st == 2:
                    cookie_str = await qr_115_finish(client, sess["app"], sess["uid"])
                    await engine.save_settings(SettingsUpdateBody(cookie_115=cookie_str))
                    engine._qr_sessions.pop(session_id, None)
                    return {"status": 2, "state": "confirmed", "message": "扫码登录成功，115 Cookie 已加密保存"}
            except Exception as exc:
                raise PublicError(502, safe_error(exc)) from None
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
            raise PublicError(502, safe_error(exc)) from None

    @router.post("/preview-route", operation_id=f"plugins.{PLUGIN_ID}.preview_route", summary="实时预演目标媒体库、路由理由与 CD2 落盘路径")
    async def preview_route_endpoint(body: PreviewRouteBody):
        return await engine.preview_route(body)

    @router.get("/search-resources", operation_id=f"plugins.{PLUGIN_ID}.search_resources", summary="多源只读搜索片源")
    async def search_resources_route(q: str = "", live: bool = False, limit: int = 40, tmdb_id: Optional[int] = None,
                                     kind: str = "", season: Optional[int] = None, providers: str = ""):
        return await engine.search_resources(q, live=live, limit=limit, tmdb_id=tmdb_id, kind=kind,
                                             season=season, providers=providers.split(",") if providers else None)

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
            "providers": body.providers,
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
            "target_episodes": body.target_episodes,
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
        return subscription_view(sub)

    @router.put("/subscriptions/{sub_id}", operation_id=f"plugins.{PLUGIN_ID}.subs.update", summary="更新订阅追更设置")
    async def update_subscription(sub_id: str, body: UpdateSubBody):
        async with engine.sub_lock(sub_id):
            return await update_locked(sub_id, body)

    async def update_locked(sub_id, body):
        sub = await engine.get_sub(sub_id)
        if not sub:
            raise PublicError(404, "订阅不存在")
        fields = getattr(body, "model_fields_set", None)
        if fields is None:
            fields = getattr(body, "__fields_set__", set())

        if body.share_password == "***":
            fields = fields - {"share_password"}
        if "target_episodes" in fields:
            sub["target_episodes"] = body.target_episodes
        if "providers" in fields:
            sub["providers"] = body.providers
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
            sub["provider_errors"] = {}

        await engine.save_sub(sub)
        return subscription_view(sub)

    @router.delete("/subscriptions/{sub_id}", operation_id=f"plugins.{PLUGIN_ID}.subs.delete", summary="删除订阅")
    async def delete_subscription(sub_id: str):
        ok = await engine.delete_sub(sub_id)
        if not ok:
            raise PublicError(404, "订阅不存在")
        return {"deleted": True}

    @router.post("/subscriptions/{sub_id}/check", operation_id=f"plugins.{PLUGIN_ID}.subs.check", summary="立即检查单条订阅")
    async def check_subscription(sub_id: str, body: Optional[EpisodeAction] = None):
        try:
            return await engine.process_subscription(sub_id, body)
        except HTTPException:
            raise
        except Exception as exc:
            raise PublicError(502, message(exc)) from None

    @router.post(
        "/deliver",
        operation_id=f"plugins.{PLUGIN_ID}.deliver",
        summary="识别文本中的 115 分享/磁力/ed2k 链接并按置信度安全入库或转入待确认收件箱",
    )
    async def deliver_link(body: DeliverBody):
        try:
            return await engine.deliver_text(body)
        except CD2Error as exc:
            raise PublicError(502, safe_error(exc)) from None

    @router.get("/inbox", operation_id=f"plugins.{PLUGIN_ID}.inbox.list", summary="获取待人工确认的投递收件箱")
    async def list_inbox():
        items = [_public_inbox_item(item) for item in await engine.list_pending_inbox()]
        return {"items": items, "total": len(items)}

    @router.post("/inbox/{item_id}/confirm", operation_id=f"plugins.{PLUGIN_ID}.inbox.confirm", summary="确认待确认收件箱条目并立即入库")
    async def confirm_inbox(item_id: str, body: InboxConfirmBody):
        try:
            result = await engine.confirm_pending_inbox(item_id, body)
            await engine.activity.record("inbox_confirmed", sub_id=result.get("sub_id"))
            return result
        except CD2Error as exc:
            raise PublicError(502, safe_error(exc)) from None

    @router.delete("/inbox/{item_id}", operation_id=f"plugins.{PLUGIN_ID}.inbox.delete", summary="忽略并删除待确认条目")
    async def delete_inbox(item_id: str):
        removed = await engine.remove_pending_inbox(item_id)
        if not removed:
            raise PublicError(404, "待确认条目不存在")
        await engine.activity.record("inbox_ignored")
        return {"deleted": True}

    @router.post("/poll", operation_id=f"plugins.{PLUGIN_ID}.poll", summary="立即执行全量追更轮询")
    async def trigger_poll():
        return await engine.poll_all()

    @router.get("/mc-bridge/state", operation_id=f"plugins.{PLUGIN_ID}.mc_bridge.state", summary="获取 MovieClaw 订阅智能分流状态与分类")
    async def get_mc_bridge_state():
        return await engine.get_mc_bridge_state()

    @router.post("/mc-bridge/sync", operation_id=f"plugins.{PLUGIN_ID}.mc_bridge.sync", summary="执行一轮 MC 订阅智能分流（网盘优先/PT 兜底/超时切回网盘）")
    async def trigger_mc_bridge_sync(body: Optional[MCBridgeSyncBody] = None):
        req = body or MCBridgeSyncBody()
        return await engine.poll_mc_bridge(dry_run=req.dry_run, limit=req.limit)

    @router.post("/mc-bridge/subscriptions/{mc_sub_id}/action", operation_id=f"plugins.{PLUGIN_ID}.mc_bridge.action", summary="对单条 MC 订阅执行智能分流控制")
    async def mc_bridge_sub_action(mc_sub_id: int, body: MCBridgeActionBody):
        return await engine.mc_bridge_action(mc_sub_id, body.action)

    @router.get("/mc-bridge/subscriptions/{mc_sub_id}/detail", operation_id=f"plugins.{PLUGIN_ID}.mc_bridge.detail", summary="获取单条 MC 订阅的缺集明细与在途状态")
    async def mc_bridge_sub_detail(mc_sub_id: int):
        return await engine.get_mc_subscription_detail(mc_sub_id)

    @router.post("/mc-bridge/batch", operation_id=f"plugins.{PLUGIN_ID}.mc_bridge.batch", summary="对多条 MC 订阅执行批量接管/豁免/预演/分流")
    async def mc_bridge_batch(body: MCBridgeBatchBody):
        return await engine.mc_bridge_batch_action(body.action, body.ids)

    @router.post("/mc-bridge/recover-paused", operation_id=f"plugins.{PLUGIN_ID}.mc_bridge.recover_paused", summary="一键安全恢复所有曾被插件暂缓的 MC 订阅")
    async def mc_bridge_recover_paused():
        return await engine.recover_all_paused_mc_subs()

    @router.get("/enhancements/status", operation_id=f"plugins.{PLUGIN_ID}.enhancements.status", summary="查看内嵌影音增强（秒传优先与爆米花适配）总状态")
    async def get_enhancements_status():
        return await engine.enhancements.status_all()

    @router.get("/enhancements/drive-rapid-first/status", operation_id=f"plugins.{PLUGIN_ID}.enhancements.rapid.status", summary="查看内嵌网盘秒传优先状态与统计")
    async def get_rapid_enhancement_status():
        return await engine.enhancements.status_rapid()

    @router.post("/enhancements/drive-rapid-first/toggle", operation_id=f"plugins.{PLUGIN_ID}.enhancements.rapid.toggle", summary="一键开启或关闭内嵌网盘秒传优先")
    async def toggle_rapid_enhancement(body: EnhancementToggleBody):
        return await engine.enhancements.toggle_rapid(body.enabled)

    @router.post("/enhancements/drive-rapid-first/reset-swept", operation_id=f"plugins.{PLUGIN_ID}.enhancements.rapid.reset_swept", summary="清空本轮已扫秒传库缓存")
    async def reset_rapid_enhancement_swept():
        return await engine.enhancements.reset_rapid_swept()

    @router.get("/enhancements/jellyfin-video-as-movie/status", operation_id=f"plugins.{PLUGIN_ID}.enhancements.jellyfin.status", summary="查看内嵌其他库适配爆米花映射状态")
    async def get_jellyfin_enhancement_status():
        return await engine.enhancements.status_jellyfin()

    @router.post("/enhancements/jellyfin-video-as-movie/toggle", operation_id=f"plugins.{PLUGIN_ID}.enhancements.jellyfin.toggle", summary="一键开启或关闭内嵌其他库适配爆米花")
    async def toggle_jellyfin_enhancement(body: EnhancementToggleBody):
        return await engine.enhancements.toggle_jellyfin(body.enabled)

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
            raise PublicError(400, "仅允许代理 TG 官方图片域名")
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
                raise PublicError(502, f"图片获取失败 ({resp.status_code})")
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
            raise PublicError(502, "图片代理异常")
        finally:
            if own_client:
                await client.aclose()

    return router
