"""MovieClaw inline plugin: expose (video, local) libraries as movies/Movie on Jellyfin compat layer only."""

from __future__ import annotations

import dataclasses
import logging
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_ROUTES
from movieclaw_sdk import plugin

logger = logging.getLogger("movieclaw.plugin.jellyfin_video_as_movie")

STATE_KEY = "enabled"
_KEY = ("video", "local")


class _MappingController:
    """In-memory reversible toggle for Jellyfin (video, local) -> (movies, Movie)."""

    def __init__(self) -> None:
        self._orig_profile: Any = None
        self._orig_item_type: str | None = None
        self._applied: bool = False
        self._compatible: bool = False
        self._compat_error: str = ""
        self._capture_originals()

    def _resolve_targets(self):
        from movieclaw_api.services.library import profile as lib_profile
        from movieclaw_jellyfin import catalog as jf_catalog

        profiles = getattr(lib_profile, "PROFILES", None)
        item_types = getattr(jf_catalog, "_ITEM_TYPES", None)
        if not isinstance(profiles, dict) or _KEY not in profiles:
            raise RuntimeError("未找到 library.profile.PROFILES[('video', 'local')]")
        if not isinstance(item_types, dict) or "video" not in item_types:
            raise RuntimeError("未找到 movieclaw_jellyfin.catalog._ITEM_TYPES['video']")
        return profiles, item_types

    def _capture_originals(self) -> None:
        try:
            profiles, item_types = self._resolve_targets()
            if self._orig_profile is None:
                self._orig_profile = profiles[_KEY]
            if self._orig_item_type is None:
                self._orig_item_type = item_types["video"]
            self._compatible = True
            self._compat_error = ""
        except Exception as exc:  # noqa: BLE001 -- defensive degradation across upgrades
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            logger.warning("jellyfin-video-as-movie 兼容检测未通过，已安全降级：%s", self._compat_error)

    def set_enabled(self, enabled: bool) -> dict[str, Any]:
        if not self._compatible:
            self._capture_originals()
        if not self._compatible:
            self._applied = False
            return self.snapshot(desired_enabled=enabled)

        try:
            profiles, item_types = self._resolve_targets()
            if enabled:
                patched = dataclasses.replace(
                    self._orig_profile,
                    jellyfin_collection="movies",
                    jellyfin_type="Movie",
                )
                profiles[_KEY] = patched
                item_types["video"] = "Movie"
                self._applied = True
                logger.info("jellyfin-video-as-movie 已开启：('video','local') → movies / Movie（内部 scraped=%s）", patched.scraped)
            else:
                profiles[_KEY] = self._orig_profile
                item_types["video"] = self._orig_item_type or "Video"
                self._applied = False
                logger.info("jellyfin-video-as-movie 已关闭：恢复为 homevideos / Video")
        except Exception as exc:  # noqa: BLE001
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            self._applied = False
            logger.warning("jellyfin-video-as-movie 切换失败，已安全降级：%s", self._compat_error)
        return self.snapshot(desired_enabled=enabled)

    def restore(self) -> None:
        if self._applied:
            self.set_enabled(False)

    def snapshot(self, desired_enabled: bool) -> dict[str, Any]:
        current_collection = None
        current_jellyfin_type = None
        current_item_type = None
        scraped = None
        try:
            profiles, item_types = self._resolve_targets()
            prof = profiles[_KEY]
            current_collection = getattr(prof, "jellyfin_collection", None)
            current_jellyfin_type = getattr(prof, "jellyfin_type", None)
            scraped = getattr(prof, "scraped", None)
            current_item_type = item_types.get("video")
        except Exception:
            pass
        return {
            "enabled": bool(desired_enabled),
            "applied": bool(self._applied),
            "compatible": bool(self._compatible),
            "compat_error": self._compat_error,
            "current": {
                "jellyfin_collection": current_collection,
                "jellyfin_type": current_jellyfin_type,
                "catalog_item_type": current_item_type,
                "internal_scraped": scraped,
            },
        }


class TogglePayload(BaseModel):
    enabled: bool


_controller = _MappingController()


@plugin(
    "jellyfin-video-as-movie",
    title="其他库适配爆米花",
    inject=(PLUGIN_ROUTES, PLUGIN_DATA),
    reloadable=True,
    disableable=True,
)
async def apply(ctx):
    store = ctx.use(PLUGIN_DATA).scoped(ctx)
    saved = await store.get(STATE_KEY, default=None)
    if saved is None:
        desired = True
        try:
            await store.set(STATE_KEY, True)
        except Exception as exc:  # noqa: BLE001
            logger.warning("jellyfin-video-as-movie 写入默认状态失败：%s", exc)
    else:
        desired = bool(saved)

    _controller.set_enabled(desired)
    ctx.effect(_controller.restore, label="restore-jellyfin-video-mapping")

    admin = APIRouter()

    @admin.get("/status", operation_id="plugins.jellyfin-video-as-movie.status", summary="查看其他库 Jellyfin 映射状态")
    async def get_status():
        val = await store.get(STATE_KEY, default=True)
        return _controller.snapshot(desired_enabled=bool(val))

    @admin.post("/toggle", operation_id="plugins.jellyfin-video-as-movie.toggle", summary="一键开启或关闭其他库映射为电影库")
    async def toggle(body: TogglePayload):
        enabled = bool(body.enabled)
        await store.set(STATE_KEY, enabled)
        return _controller.set_enabled(enabled)

    routes = ctx.use(PLUGIN_ROUTES)
    routes.mount(ctx, admin, zone="admin")
