"""Subscription lifecycle, persistence, discovery and scheduling."""
import asyncio
from copy import copy
from inspect import signature
from weakref import WeakValueDictionary
import logging
import posixpath
import re
import time
import uuid
import httpx
from typing import Any, Dict, List, Optional
from dataclasses import asdict
from fastapi import HTTPException, Request
from providers import NAMES, Circuit, SECRETS, aggregate, safe_error, endpoint
from providers.re0 import Re0
from cd2_client import CD2Client, CD2Error, normalize_cd2_path, validate_safe_delete_path
from yunpan_sources import (
    Candidate, contains_other_season, evaluate_candidate_match, extract_media_specs,
    extract_seasons_mentioned, extract_zh_episode_numbers,
    score_media_quality, parse_115_share_code, title_matches_resource,
)
from .models import (
    PLUGIN_ID, KEY_SETTINGS, KEY_SUBS_LEGACY, KEY_SUB_INDEX, KEY_PENDING_INBOX, KEY_LAST_POLL,
    KEY_RE0_CHECKIN, RE0_MAX_RESOLVES_PER_CHECK, logger, _sub_key, PluginSettings, SettingsUpdateBody,
    _trim_json_list,
)
from .activity import Activity
from .models import BoundedStore, PublicError, check_size
from .routing import RoutingMixin
from .diagnostics import DiagnosticsMixin, diagnose, message
from .episodes import number, targeted
from .delivery import DeliveryMixin
from .channels import ChannelsMixin
from .transfer import TransferMixin
from .mc_bridge import MCBridgeMixin
from .enhancements import EnhancementManager
from .auto_tidy import AutoTidyMixin


class SubEngine(AutoTidyMixin, RoutingMixin, TransferMixin, DiagnosticsMixin, ChannelsMixin, DeliveryMixin, MCBridgeMixin):
    """Orchestrates discovery, 4-defense anti-mismatch, CD2 staging/upgrade/move, and MovieClaw scan."""

    def __init__(
        self,
        store: Any,
        ops: Any,
        *,
        http_client: Optional[httpx.AsyncClient] = None,
        cd2_factory: Any = None,
        emit_event: Any = None,
        log: Optional[logging.Logger] = None,
    ) -> None:
        self.store = BoundedStore(store)
        self.ops = ops
        self.http_client = http_client
        self.cd2_factory = cd2_factory
        self.emit_event = emit_event
        self.log = log or logger
        self.activity = Activity(self.store, self.log)
        self.enhancements = EnhancementManager(self.store, log=self.log)
        self.circuits = {name: Circuit(name, self.activity) for name in NAMES}
        self.sites = {}
        self.health_errors = {}
        self.auth_lock = asyncio.Lock()
        self.checkin_lock = asyncio.Lock()
        self.unlock_lock = asyncio.Lock()
        self.sub_locks = WeakValueDictionary()
        self._destination_locks = WeakValueDictionary()
        self._batch_check_lock = asyncio.Lock()
        self._last_batch_check = 0.0
        self._tidy_lock = asyncio.Lock()
        self._tidy_next = 0.0
        self._tidy_host_scheduled = False
        self._tidy_fallback_task: Optional[asyncio.Task] = None
        self._scan_retry_delay = 6.0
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

    _strm_archive_hook = None
    _strm_cookie_getter = None

    def set_strm_archive_hook(self, hook):
        self._strm_archive_hook = hook

    def _notify_strm_archived(self, reason: str = 'archive') -> bool:
        hook = self._strm_archive_hook
        if not callable(hook):
            return False
        try:
            try:
                signature(hook).bind(reason)
            except TypeError:
                return bool(hook())
            except ValueError:
                pass  # Some extension callables have no inspectable signature.
            return bool(hook(reason))
        except Exception:
            return False

    def set_strm_cookie_getter(self, getter):
        self._strm_cookie_getter = getter

    def _strm_cookie(self):
        try:
            return (self._strm_cookie_getter() or '').strip() if self._strm_cookie_getter else ''
        except Exception:
            return ''

    def strm_cookie_available(self):
        return bool(self._strm_cookie())

    def effective_cookie_115(self, settings):
        return settings.cookie_115.strip() or (self._strm_cookie() if settings.reuse_strm_cookie else '')

    async def _transfer_share_link(self, cd2, http, sub, share_url, password, target_info, settings, **kwargs):
        runtime = settings.model_copy(update={'cookie_115': self.effective_cookie_115(settings)})
        return await super()._transfer_share_link(cd2, http, sub, share_url, password, target_info, runtime, **kwargs)

    async def health_matrix(self):
        settings = await self.get_settings()
        cookie = self.effective_cookie_115(settings)
        # Keep the probe snapshot isolated from concurrent requests and persistence.
        async def snapshot():
            return settings.model_copy(update={'cookie_115': cookie})

        probe = copy(self)
        probe.get_settings = snapshot
        rows = await DiagnosticsMixin.health_matrix(probe)
        rows['cookie_115']['reused_strm'] = bool(cookie and not settings.cookie_115.strip())
        return rows

    async def get_settings(self) -> PluginSettings:
        raw = await self.store.get(KEY_SETTINGS, default={}) or {}
        return PluginSettings.model_validate(raw)

    async def save_settings(self, update: SettingsUpdateBody, *, request: Optional[Request] = None) -> PluginSettings:
        async with self.unlock_lock, self.auth_lock:
            before = await self.get_settings()
            merged = await self._save_settings(update, request)
        if before.mc_bridge_enabled and not merged.mc_bridge_enabled:
            try:
                await self.recover_all_paused_mc_subs()
            except Exception as exc:
                self.log.warning("关闭 MC 智能分流时自动恢复暂停订阅异常: %s", safe_error(exc))
        return merged

    async def _save_settings(self, update, request):
        current = await self.get_settings()
        # Compare and write under the same locks. A stale settings form must
        # never restore a previously disabled mode without fresh authorization.
        if (update.staging_cleanup_mode == "permanent_after_verify" and
                current.staging_cleanup_mode != "permanent_after_verify"):
            user = (getattr(request.state, "user", None) or request.scope.get("user")) if request else None
            admin = user.get("is_admin") if isinstance(user, dict) else getattr(user, "is_admin", None)
            if admin is not True:
                raise PublicError(403, "需要宿主确认管理员身份才能开启永久清理，可改用仅清理空目录")
        patch = update.model_dump(exclude_none=True)
        if patch.get("cd2_token") == "***":
            patch.pop("cd2_token", None)
        if patch.get("cookie_115") == "***":
            patch.pop("cookie_115", None)
        if patch.get("pansou_password") == "***":
            patch.pop("pansou_password", None)
        if patch.get("re0_proxy_secret") == "***":
            patch.pop("re0_proxy_secret", None)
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
        credentials = {k: patch.pop(k) for k in SECRETS if k in patch}
        credentials = {k: v.strip() for k, v in credentials.items() if v.strip() != "***"}
        try:
            merged = PluginSettings.model_validate({**current.model_dump(), **patch})
            endpoint(merged.re0_base_url)
            endpoint(merged.nullbr_base_url)
            endpoint(merged.re0_proxy_base)
        except Exception:
            raise PublicError(422, "请检查来源地址、预算、页数和间隔") from None
        # Old clients send every field, including empty strings for absent secrets.
        # Compare before deriving any implicit token resets.
        for key, value in list(credentials.items()):
            if value == (await self.store.get(key, default="") or ""):
                del credentials[key]
        app_changed = merged.re0_base_url != current.re0_base_url or merged.re0_client_id != current.re0_client_id
        if app_changed:
            for k in SECRETS[:3]:
                credentials.setdefault(k, "")
        if merged.nullbr_base_url != current.nullbr_base_url:
            credentials.setdefault("nullbr_api_key", "")
        if "re0_access_token" in credentials:
            credentials.setdefault("re0_refresh_token", "")
            await self.store.set("re0_expires", 0, secret=True)
        if app_changed or "re0_access_token" in credentials or "re0_app_secret" in credentials:
            await self.store.set("re0_oauth", {}, secret=True)
        if app_changed or "re0_access_token" in credentials or merged.re0_proxy_base != current.re0_proxy_base:
            await self.store.set(KEY_RE0_CHECKIN, {}, secret=False)
            self._re0_account_cache = None
        for key, value in credentials.items():
            await self.store.set(key, value, secret=True)
        await self.store.set(KEY_SETTINGS, merged.model_dump(), secret=True)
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
            migrated = []
            for sid, sub in legacy.items():
                if not isinstance(sub, dict):
                    continue
                sid_s = str(sub.get("id") or sid)
                record = dict(sub, id=sid_s)
                check_size(record)
                migrated.append(record)
                ids.append(sid_s)
            check_size(ids)
            for record in migrated:
                await self.store.set(_sub_key(record["id"]), record, secret=False)
            await self.store.set(KEY_SUB_INDEX, ids, secret=False)
            await self._store_delete(KEY_SUBS_LEGACY)
            self.log.info("已将 %d 条旧订阅平滑迁移至分键存储", len(ids))
            return ids
        await self.store.set(KEY_SUB_INDEX, [], secret=False)
        return []

    async def list_subs(self, *, readonly=False, poll_errors=None) -> List[Dict[str, Any]]:
        async with self._store_lock:
            if readonly:
                ids = await self.store.get(KEY_SUB_INDEX, default=None)
                if not isinstance(ids, list):
                    legacy = await self.store.get(KEY_SUBS_LEGACY, default={}) or {}
                    rows = [dict(row, id=str(row.get("id") or sid)) for sid, row in legacy.items()
                            if isinstance(row, dict)]
                    return sorted(rows, key=lambda row: number(row.get("created_at")), reverse=True)
            else:
                ids = await self._ensure_subs_migrated()
        items: List[Dict[str, Any]] = []
        for sid in ids:
            try:
                sub = await self.store.get(_sub_key(sid), default=None)
                if isinstance(sub, dict) and sub.get('id') == sid:
                    items.append(sub)
                elif poll_errors is not None:
                    raise ValueError('订阅记录无效')
            except Exception as exc:
                if poll_errors is None:
                    raise
                poll_errors.append(dict(sub_id=sid, title='', error=message(exc), diagnostic=diagnose(exc)))
                await self.activity.record('check', sub_id=sid, level='error')
        items.sort(key=lambda x: number(x.get("created_at")), reverse=True)
        return items

    def sub_lock(self, sub_id):
        # Hold a strong reference for the duration of the context, including waiters.
        return self.sub_locks.setdefault(sub_id, asyncio.Lock())

    async def read_sub(self, sub_id):
        sub = await self.store.get(_sub_key(sub_id), default=None)
        if not sub:
            legacy = await self.store.get(KEY_SUBS_LEGACY, default={}) or {}
            sub = legacy.get(sub_id)
        if not isinstance(sub, dict) or str(sub.get('id') or sub_id) != sub_id:
            raise PublicError(404, '订阅不存在')
        return dict(sub, id=sub_id)

    async def get_sub(self, sub_id: str) -> Optional[Dict[str, Any]]:
        async with self._store_lock:
            await self._ensure_subs_migrated()
        sub = await self.store.get(_sub_key(sub_id), default=None)
        return sub if isinstance(sub, dict) and sub.get("id") == sub_id else None

    async def save_sub(self, sub: Dict[str, Any]) -> Dict[str, Any]:
        sid = str(sub["id"])
        # Cap per-sub lists so one single subscription can never approach 64KB
        if isinstance(sub.get("landed_files"), list) and len(sub["landed_files"]) > 400:
            sub["landed_files"] = sub["landed_files"][-400:]
        check_size(sub)
        async with self._store_lock:
            ids = await self._ensure_subs_migrated()
            if sid not in ids:
                check_size([*ids, sid])
            await self.store.set(_sub_key(sid), sub, secret=False)
            if sid not in ids:
                ids.append(sid)
                await self.store.set(KEY_SUB_INDEX, ids, secret=False)
        return sub

    async def delete_sub(self, sub_id: str) -> bool:
        async with self.sub_lock(sub_id), self._store_lock:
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
            if not trimmed:
                raise PublicError(413, '投递内容过大，请缩减内容后重试')
            await self.store.set(KEY_PENDING_INBOX, trimmed, secret=False)
        await self.activity.record("inbox_queued")
        return entry

    async def remove_pending_inbox(self, item_id: str, *, for_transfer=False) -> Optional[Dict[str, Any]]:
        async with self._store_lock:
            items = await self.list_pending_inbox()
            found = None
            kept: List[Dict[str, Any]] = []
            for it in items:
                if it.get("id") == item_id and found is None:
                    if for_transfer and it.get("source") == "auto_tidy":
                        raise PublicError(409, "整理摘要仅供查看，请在云盘目录中核对")
                    found = it
                else:
                    kept.append(it)
            if found is not None:
                await self.store.set(KEY_PENDING_INBOX, kept, secret=False)
        return found

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _make_cd2(self, settings: PluginSettings) -> CD2Client:
        if self.cd2_factory:
            return self.cd2_factory(settings)
        return CD2Client(
            settings.cd2_endpoint,
            settings.cd2_token,
            pace_seconds=settings.pace_seconds,
        )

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
            self.log.debug("发送通知事件失败 (%s): %s", event_name, safe_error(exc))

    async def batch(self, body):
        if len(set(body.ids)) != len(body.ids):
            raise PublicError(422, '请勿重复选择订阅')
        results = []
        for sid in body.ids:
            row = dict(sub_id=sid, ok=False)
            try:
                if body.action == 'check':
                    # Also serialize simultaneous batches, without blocking independent manual checks.
                    async with self._batch_check_lock:
                        pace = max(0.25, (await self.get_settings()).pace_seconds)
                        wait = self._last_batch_check + pace - time.monotonic()
                        if wait > 0:
                            await asyncio.sleep(wait)
                        self._last_batch_check = time.monotonic()
                        result = await self.process_subscription(sid)
                        row.update(status=result['status'], landed_count=len(result.get('landed') or []))
                else:
                    async with self.sub_lock(sid):
                        sub = await self.get_sub(sid)
                        if not sub:
                            raise PublicError(404, '订阅不存在')
                        if sub.get('status') != 'completed':
                            sub['status'] = 'paused' if body.action == 'pause' else 'active'
                            await self.save_sub(sub)
                        row.update(status=sub['status'])
                row['ok'] = True
            except HTTPException as exc:
                row['diagnostic'] = diagnose(exc.detail)
            except Exception as exc:
                row['diagnostic'] = diagnose(exc)
            results.append(row)
        failed = sum(not row['ok'] for row in results)
        await self.activity.record('batch_' + body.action, checked=len(results), failed=failed,
                                   level='warn' if failed else 'info')
        return dict(action=body.action, results=results)

    async def process_subscription(self, sub_id: str, action=None) -> Dict[str, Any]:
        async with self.sub_lock(sub_id):
            return await self._run_check(sub_id, action)

    async def _run_check(self, sub_id, action=None):
        context = dict(kind='episode' if action else 'check', sub_id=sub_id)
        if action:
            season = action.season or (await self.read_sub(sub_id)).get('season') or 1
            context.update(season=int(season), episode=action.target_episodes[0])
        try:
            result = (await self._process_subscription(sub_id, action) if action else
                      await self._process_subscription(sub_id))
        except Exception as exc:
            if not isinstance(exc, HTTPException) or exc.status_code not in (404, 409, 422):
                await self.activity.record(**context, level='error')
            raise
        landed = result.get('landed') or []
        upgrades = sum(str(label).endswith('(洗版)') for label in landed)
        await self.activity.record(**context, level='warn' if result.get('source_warning') else 'info',
                                   landed=len(landed) - upgrades, upgraded=upgrades, skipped=int(not landed))
        return result

    async def _process_subscription(self, sub_id, action=None):
        original = await self.get_sub(sub_id)
        if not original:
            raise PublicError(404, '订阅不存在')
        sub = targeted(original, action)
        if sub.get('status') == 'completed' and not action:
            return dict(sub_id=sub_id, status='completed', landed=[])
        if action:
            if sub.get('pending_offline') or (sub.get('mode') != 'search' and
                    (sub.get('share_url') or '').strip().lower().startswith(('magnet:', 'ed2k://'))):
                raise PublicError(409, '单集检查无法接管离线任务，请使用常规检查')
            sub['status'] = 'active'

        async def persist():
            if action:
                # A scoped run may complete its own one-episode selection. Never apply
                # that status, season, or target to the whole subscription.
                for field in ('season', 'total_episodes', 'target_episodes', 'status'):
                    if field in original:
                        sub[field] = original[field]
                    else:
                        sub.pop(field, None)
                choices = sub.get('target_episodes') or range(1, int(sub.get('total_episodes') or 0) + 1)
                have = set(sub.get('landed_episodes') or [])
                if (choices and not sub.get('best_version') and sub.get('status') == 'active' and
                        all(f"S{int(sub.get('season') or 1):02d}E{ep:02d}" in have for ep in choices)):
                    sub['status'] = 'completed'
            sub.pop('_targeted_cross_season', None)
            await self.save_sub(sub)

        settings = await self.get_settings()
        if not settings.cd2_endpoint or not settings.cd2_token:
            exc = CD2Error("请先在设置中配置 CloudDrive2 地址与 API Token")
            sub.update(last_error=message(exc), last_checked_at=int(time.time()))
            await persist()
            raise exc

        cd2 = self._make_cd2(settings)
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
            sub["provider_errors"] = {}

            # 1. Finish any in-flight offline download first
            if sub.get("pending_offline"):
                got_off = await self._check_pending_offline(cd2, sub, target_info, settings, stats=stats)
                landed_total.extend(got_off)
                quota_left = max(0, quota_left - len(got_off))

            mode = sub.get("mode", "search")

            # 2. Direct share-link watch or oneshot link
            if mode in ("share_watch", "oneshot") and sub.get("share_url") and quota_left > 0 and sub.get("status") != "completed":
                url = sub["share_url"].strip()
                if url.lower().startswith(("magnet:", "ed2k://")):
                    if not sub.get("pending_offline"):
                        staging_dir = normalize_cd2_path(
                            posixpath.join(settings.staging_root, f"{sub['id']}_off_{uuid.uuid4().hex}")
                        )
                        validate_safe_delete_path(staging_dir, settings.staging_root)
                        await cd2.ensure_folder(staging_dir)
                        await cd2.add_offline_files(url, staging_dir)
                        sub["pending_offline"] = {"url": url, "staging_dir": staging_dir, "created_at": int(time.time())}
                else:
                    res = await self._transfer_share_link(
                        cd2,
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

            # 3. Search mode with shared discovery and deferred RE0 resolution
            elif (mode == "search" and not sub.get("pending_offline") and quota_left > 0
                  and sub.get("status") != "completed"):
                raw_candidates = await self._discover_candidates(http, sub, settings)
                tried = [u for u in sub.get("tried_urls") or [] if u.startswith(("magnet:", "ed2k://"))]
                scored_candidates: List[tuple[int, int, Candidate]] = []

                for cand in raw_candidates:
                    if cand.link_type != "115" and cand.url in tried:
                        continue
                    if cand.source in ("re0", "nullbr") and not cand.title.strip():
                        continue
                    if cand.fee in ("unknown", "pending"):
                        continue
                    paid = cand.fee == "locked"
                    if paid and settings.re0_unlock_mode != "auto_unlock_with_budget":
                        continue
                    stats["candidates_seen"] = stats.get("candidates_seen", 0) + 1
                    ok_match, reason, bonus = self._match(sub, cand.title, source=cand.source)
                    if not ok_match:
                        stats[reason] = stats.get(reason, 0) + 1
                        continue
                    quality_ok, q_score, _ = score_media_quality(
                        cand.title, strict=paid or not cand.url,
                        prefer_resolution=settings.prefer_resolution,
                        prefer_source=settings.prefer_source,
                        prefer_chinese_sub=settings.prefer_chinese_sub,
                    )
                    # Prefer 115 share links over magnet/ed2k, then higher match+quality score
                    if not quality_ok:
                        continue
                    link_pri = 2 if paid else (0 if cand.link_type == "115" else 1)
                    scored_candidates.append((link_pri, -(bonus + q_score), cand))

                scored_candidates.sort(key=lambda x: (x[0], x[1]))

                paid_attempted = False
                resolve_left = RE0_MAX_RESOLVES_PER_CHECK
                resolved_codes = set()
                cloud_keys = None
                re0 = Re0(self, http, settings)
                for _, _, cand in scored_candidates:
                    if quota_left <= 0:
                        stats["quota_skipped"] = stats.get("quota_skipped", 0) + 1
                        break
                    if not cand.url:
                        if cand.source != "re0" or not cand.slug:
                            continue
                        paid = cand.fee == "locked"
                        if paid and (paid_attempted or landed_total or sub.get("pending_offline")):
                            break
                        if resolve_left <= 0:
                            stats["resolve_deferred"] = stats.get("resolve_deferred", 0) + 1
                            continue
                        if cloud_keys is None:
                            # One successful target scan per check. Newly moved episodes are
                            # also considered below via the live subscription state.
                            baseline = await self._scan_cloud_baseline(
                                cd2, target_info["cd2_entry_path"], sub["kind"],
                                int(sub.get("season") or 1), settings, strict=True
                            )
                            cloud_keys = set(baseline)
                        if not self._missing_for_resolution(sub, cand, cloud_keys):
                            continue
                        resolve_left -= 1
                        try:
                            if paid:
                                paid_attempted = True
                                cand = await re0.unlock(cand, "auto_unlock_with_budget")
                            else:
                                cand = await re0.resolve(cand)
                        except Exception as exc:
                            sub["provider_errors"]["re0"] = message(exc)
                            resolve_left = 0
                            continue
                        if not cand.url:
                            # A corrected price is a normal result, not a failed provider.
                            stats["price_changed"] = stats.get("price_changed", 0) + 1
                            continue
                    if cand.link_type == "115":
                        code, _ = parse_115_share_code(cand.url)
                        if not code or code in resolved_codes:
                            continue
                        resolved_codes.add(code)
                        res = await self._transfer_share_link(
                            cd2,
                            http,
                            sub,
                            cand.url,
                            cand.password,
                            target_info,
                            settings,
                            use_snap_precheck=False,
                            verify_snap_content=True,  # Defense 3!
                            source=cand.source,
                            stats=stats,
                            remaining_quota=quota_left,
                        )
                        got = res.get("landed") or []
                        landed_total.extend(got)
                        quota_left = max(0, quota_left - len(got))
                        if sub.get("status") == "completed" or (action and got):
                            break
                    elif not action and cand.link_type in ("magnet", "ed2k"):
                        tried.append(cand.url)
                        staging_dir = normalize_cd2_path(
                            posixpath.join(settings.staging_root, f"{sub['id']}_off_{uuid.uuid4().hex}")
                        )
                        validate_safe_delete_path(staging_dir, settings.staging_root)
                        await cd2.ensure_folder(staging_dir)
                        await cd2.add_offline_files(cand.url, staging_dir)
                        sub["pending_offline"] = {
                            "url": cand.url,
                            "staging_dir": staging_dir,
                            "created_at": int(time.time()),
                        }
                        break
                sub["tried_urls"] = tried[-120:]  # Legacy offline links only

            sub["last_stats"] = stats
            await persist()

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
                "source_warning": any(e != '未配置 PanSou' for e in sub['provider_errors'].values()),
                "stats": stats,
            }
        except Exception as exc:
            sub["last_error"] = message(exc)
            sub["last_stats"] = stats
            sub["last_checked_at"] = int(time.time())
            share_u = (sub.get("share_url") or "").strip().lower()
            if (
                sub.get("mode") == "oneshot"
                and share_u
                and not share_u.startswith(("magnet:", "ed2k://"))
                and not sub.get("pending_offline")
                and not sub.get("landed_files")
            ):
                sub["status"] = "paused"
            await persist()
            await self._notify(f"{PLUGIN_ID}.error", {"title": sub["title"], "reason": sub["last_error"]})
            raise
        finally:
            await cd2.close()
            if own_http:
                await http.aclose()

    @staticmethod
    def _missing_for_resolution(sub, hit, existing):
        if hit.fee == "locked" and any(error != "未配置 PanSou" for error in sub.get("provider_errors", {}).values()):
            return False
        title_candidates = [
            t for t in (sub.get("title"), sub.get("original_title"), sub.get("english_title"))
            if str(t or "").strip()
        ]
        if not sub.get("tmdb_id") or not title_candidates or not title_matches_resource(hit.title, title_candidates):
            return False
        season = int(sub.get("season") or 1)
        kind = sub.get("kind")
        if kind == "tv" and contains_other_season(hit.title, season):
            return False
        total = int(sub.get("total_episodes") or 0)
        free_cross_target = (
            not total
            and hit.fee in ("free", "unlocked")
            and bool(sub.get("_targeted_cross_season"))
            and bool(sub.get("allow_multi_season"))
            and bool(sub.get("target_episodes"))
        )
        upper = max(sub["target_episodes"]) if free_cross_target else total
        if kind == "tv" and not 0 < upper <= 10000:
            return False
        if kind == "movie":
            return not sub.get("landed_files") and "MOVIE" not in existing
        have = set(sub.get("landed_episodes") or []) | existing
        target_eps = sub.get("target_episodes") or []
        if target_eps:
            wanted_eps = {
                int(i) for i in target_eps
                if 1 <= int(i) <= upper and f"S{season:02d}E{int(i):02d}" not in have
            }
        else:
            wanted_eps = {i for i in range(1, upper + 1) if f"S{season:02d}E{i:02d}" not in have}
        if not wanted_eps:
            return False

        # 1. Explicit SxxExx ranges (supports '-', '~', '—', '–', '至', '+' like S02E01—E02 / S04E03+04)
        sxx_matches = re.findall(
            r"(?i)S(\d{1,2})[ ._-]*E(\d{1,4})(?:\s*([-~—–至+]+)\s*E?(\d{1,4}))?",
            hit.title,
        )
        if sxx_matches:
            for sn, start, sep, end in sxx_matches:
                if int(sn) != season:
                    continue
                s_ep = max(1, int(start))
                if not end:
                    cand_eps = {s_ep} if s_ep <= upper else set()
                elif sep == "+":
                    e_ep = int(end)
                    cand_eps = {ep for ep in (s_ep, e_ep) if 1 <= ep <= upper}
                else:
                    e_ep = min(upper, int(end))
                    cand_eps = set(range(s_ep, e_ep + 1)) if e_ep >= s_ep else set()
                if cand_eps & wanted_eps:
                    return True
            return False

        explicit_seasons = extract_seasons_mentioned(hit.title)
        # 2. Explicit Chinese/numeric episode ranges (allowed for S01 or when current season is explicitly tagged)
        if season in explicit_seasons or (season == 1 and not explicit_seasons):
            zh_eps = extract_zh_episode_numbers(hit.title, upper=upper)
            if zh_eps:
                return bool(zh_eps & wanted_eps)

        # 3. Season-locked whole-season / multi-season pack (e.g. "S01.2160p.NF.WEB-DL", "S01-S02 全", "第二季 完结")
        if season in explicit_seasons:
            return True

        # 4. Zero-cost free/unlocked TV share on S01 with bare title: resolve free link & inspect real files via 115 snap
        if hit.fee in ("free", "unlocked") and season == 1 and not explicit_seasons:
            return True

        return False

    @staticmethod
    def _match(sub, title, snapshot=False, source=""):
        alt_titles = [
            t for t in (sub.get("original_title"), sub.get("english_title"))
            if str(t or "").strip()
        ]
        src_l = str(source or "").strip().lower()
        require_title = src_l in ("tg", "pansou")
        return evaluate_candidate_match(
            title,
            sub_title=sub.get("title") or "",
            sub_year=sub.get("year"),
            sub_tmdb_id=sub.get("tmdb_id"),
            sub_alt_titles=alt_titles,
            require_title_match=require_title,
            kind=sub.get("kind") or "tv",
            is_anime=bool(sub.get("is_anime")),
            season=int(sub.get("season") or 1),
            allow_multi_season=bool(sub.get("allow_multi_season")),
            include_keywords=sub.get("include_keywords"),
            exclude_keywords=sub.get("exclude_keywords"),
            has_homonym_conflict=not snapshot and bool(sub.get("has_homonym_conflict")),
        )

    async def _discover_candidates(self, http, sub, settings, *, readonly: bool = False):
        keywords = sub.get("keywords") or [sub["title"]]
        is_readonly = bool(readonly or sub.get("readonly"))
        hits, counts, errors = await aggregate(
            self, http, settings, dict(sub, q=keywords[0], keywords=keywords, readonly=is_readonly)
        )
        sub["provider_counts"] = counts
        sub["provider_errors"] = {key: value if value == '未配置 PanSou' else message(value)
                                  for key, value in errors.items()}
        return hits

    # ------------------------------------------------------------------
    # Resource Search & Full Poll
    # ------------------------------------------------------------------

    async def search_resources(self, query, *, live=False, limit=40, tmdb_id=None, kind=None, season=None, providers=None):
        q, limit = query.strip(), max(1, min(200, limit))
        cfg = await self.get_settings()
        hits, counts, errors = [], {}, {}
        http, own = await self._http()
        try:
            if q:
                hits, counts, errors = await aggregate(self, http, cfg, dict(q=q, live=live, limit=limit,
                    tmdb_id=tmdb_id, kind=kind, season=season, providers=providers))
        finally:
            if own:
                await http.aclose()
        items = [dict(asdict(h), specs=extract_media_specs(h.title)[:5]) for h in hits[:limit]]
        return dict(query=q, pansou_configured=bool(cfg.pansou_url), pansou_error=errors.get("pansou", ""),
                    tg_errors=[{"error": errors["tg"]}] if "tg" in errors else [], errors=errors, items=items,
                    counts=dict(counts, total=len(hits)), re0_unlock_mode=cfg.re0_unlock_mode)

    async def poll_all(self) -> Dict[str, Any]:
        if self._poll_lock.locked():
            return {"status": "busy", "checked": 0, "landed": 0, "errors": []}
        async with self._poll_lock:
            try:
                if "tg" in (await self.get_settings()).enabled_providers:
                    await self.sync_tg_channels()
            except Exception as exc:
                self.log.warning("轮询前同步 TG 缓存异常: %s", safe_error(exc))
            errors = []
            subs = await self.list_subs(poll_errors=errors)
            checked = len(errors)
            landed_count = 0
            for sub in subs:
                if sub.get("status") != "active":
                    continue
                checked += 1
                try:
                    async with self.sub_lock(sub['id']):
                        current = await self.get_sub(sub['id'])
                        if not current or current.get('status') != 'active':
                            checked -= 1
                            continue
                        res = await self._run_check(sub['id'])
                    landed_count += len(res.get("landed") or [])
                except Exception as exc:
                    errors.append({"sub_id": sub.get("id", ""), "title": sub.get("title", ""),
                                   "error": message(exc), "diagnostic": diagnose(exc)})
            re0_checkin_stat = None
            try:
                cfg_now = await self.get_settings()
                if cfg_now.re0_auto_checkin:
                    http_ck, own_ck = await self._http()
                    try:
                        re0_checkin_stat = await Re0(self, http_ck, cfg_now).maybe_auto_checkin()
                    finally:
                        if own_ck:
                            await http_ck.aclose()
            except Exception as exc:
                self.log.warning("影巢自动签到异常: %s", safe_error(exc))
            mc_bridge_stat = None
            try:
                mc_bridge_stat = await self.poll_mc_bridge()
            except Exception as exc:
                self.log.warning("轮询 MC 智能分流异常: %s", safe_error(exc))
            mc_bridge_brief = None
            if isinstance(mc_bridge_stat, dict):
                mc_bridge_brief = {
                    k: mc_bridge_stat.get(k)
                    for k in ("enabled", "eligible", "checked", "landed", "reclaimed", "pt_fallback", "recovered_paused")
                    if k in mc_bridge_stat
                }
            summary = {
                "at": int(time.time()),
                "checked": checked,
                "landed": landed_count,
                "errors": errors,
                "mc_bridge": mc_bridge_brief,
                "re0_checkin": {
                    "checked_in": bool(re0_checkin_stat.get("checked_in")),
                    "points": int(re0_checkin_stat.get("points") or 0),
                } if isinstance(re0_checkin_stat, dict) else None,
            }
            await self.store.set(KEY_LAST_POLL, dict(summary, errors=_trim_json_list(errors, max_bytes=42000)), secret=False)
            await self.activity.record('poll', checked=checked, landed=landed_count, failed=len(errors),
                                       level='warn' if errors else 'info')
            return summary
