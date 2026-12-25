"""Built-in MovieClaw inline enhancements fused into yunpan-sub (v0.21.0).

Replaces the two standalone inline companion plugins with zero external plugin dependency:
1. RapidFirstController (drive-rapid-first):
   - Wraps `movieclaw_api.services.jobs.resolve_job_handler` & `uploads.run_upload_job` in memory.
   - Phase 1 (rapid_only): fingerprints & rapid-uploads all hits first; defers slow parts.
   - Cross-library yield: once a library finishes Phase 1 and another queued library hasn't,
     syncs sidecars, yields cleanly, and re-enqueues to queue tail after 3s.
2. JellyfinVideoAsMovieController (jellyfin-video-as-movie):
   - Exposes `('video', 'local')` libraries as `movies / Movie` on the Jellyfin compat layer
     (for NetEase VidHub / 网易爆米花), keeping MovieClaw's internal `scraped=False` untouched.

Both controllers are strictly reversible, upgrade-safe (verify upstream symbols before patching,
degrade gracefully if upstream internals change or add native support), and restore exact host
originals on toggle-off, reload, disable, or uninstall.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import logging
from pathlib import Path, PurePath
from typing import Any, Dict, Optional

from .models import KEY_ENHANCEMENTS

RAPID_FIRST_VERSION = "1.1.0-builtin"
JELLYFIN_ADAPTER_VERSION = "1.1.0-builtin"
REQUEUE_DELAY_SECONDS = 3.0
_VIDEO_LOCAL_KEY = ("video", "local")


class _DeferredSlowUpload(Exception):
    """未命中秒传、需走分片实传：先延后，优先把所有能秒传的文件传完。"""


class RapidFirstController:
    """In-memory reversible controller for rapid-first `drive.upload` scheduling."""

    def __init__(self, log: Optional[logging.Logger] = None) -> None:
        self._log = log or logging.getLogger("yunpan-sub.rapid_first")
        self._orig_resolve: Any = None
        self._orig_run_upload_job: Any = None
        self._applied: bool = False
        self._compatible: bool = False
        self._compat_error: str = ""
        self._native_supported: bool = False
        self._rapid_swept_libraries: set[int] = set()
        self._stats: dict[str, int] = {
            "runs": 0,
            "rapid_hits": 0,
            "deferred_slow_events": 0,
            "cross_library_yields": 0,
        }
        self._capture_originals()

    def _resolve_modules(self) -> tuple[Any, Any, Any, Any, Any, Any, Any]:
        from movieclaw_api.i18n import stored as i18n_stored
        from movieclaw_api.services import jobs as jobs_svc
        from movieclaw_api.services.drives import registry as drive_registry
        from movieclaw_api.services.drives import uploads as uploads_svc
        from movieclaw_db import engine as db_engine
        from movieclaw_db.models import base as db_base
        from movieclaw_db.models import job as job_model
        from movieclaw_db.models import library as library_model
        from movieclaw_db.repositories import (
            drive_account_repo,
            library_cloud_repo,
        )
        from movieclaw_sdk import drives as dv

        required_uploads = (
            "JOB_TYPE",
            "RETRY_FAILED_AFTER",
            "MAX_CHALLENGE_BYTES",
            "LocalChanged",
            "_Uploader",
            "run_upload_job",
            "fingerprint_for",
            "remote_dir_for",
            "read_range",
            "enqueue",
            "_sync_sidecars",
            "_drive_error_to_job",
            "_fail",
        )
        missing = [attr for attr in required_uploads if not hasattr(uploads_svc, attr)]
        if missing:
            raise RuntimeError(f"uploads 缺少符号：{', '.join(missing)}")

        for attr in ("_verify", "_send_parts", "call", "dir_id", "progress"):
            if not hasattr(uploads_svc._Uploader, attr):
                raise RuntimeError(f"_Uploader 缺少方法：{attr}")

        if not callable(getattr(jobs_svc, "resolve_job_handler", None)):
            raise RuntimeError("jobs.resolve_job_handler 不可用")

        if not hasattr(job_model, "Job") or not hasattr(job_model, "JobStatus"):
            raise RuntimeError("movieclaw_db.models.job 缺少 Job/JobStatus")

        return (
            jobs_svc,
            uploads_svc,
            db_engine,
            db_base,
            (job_model, library_model, drive_account_repo, library_cloud_repo),
            (i18n_stored, drive_registry),
            dv,
        )

    def _detect_native_support(self, uploads_svc: Any) -> bool:
        """Detect if a future upstream MovieClaw already ships rapid-first natively."""
        try:
            upload_sig = inspect.signature(uploads_svc._Uploader.upload)
            if "rapid_only" in upload_sig.parameters or "rapid_first" in upload_sig.parameters:
                return True
        except (TypeError, ValueError):
            pass
        return False

    def _capture_originals(self) -> None:
        try:
            jobs_svc, uploads_svc, *_ = self._resolve_modules()
            if self._orig_resolve is None:
                self._orig_resolve = jobs_svc.resolve_job_handler
            if self._orig_run_upload_job is None:
                self._orig_run_upload_job = uploads_svc.run_upload_job
            self._native_supported = self._detect_native_support(uploads_svc)
            if self._native_supported:
                self._compatible = False
                self._compat_error = "宿主当前版本已自带秒传优先逻辑，内嵌增强自动退让"
                self._log.info("内嵌秒传优先检测到宿主已原生支持，自动退让")
            else:
                self._compatible = True
                self._compat_error = ""
        except Exception as exc:  # noqa: BLE001 -- defensive degradation
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            self._log.debug("内嵌秒传优先兼容检测未通过，安全降级：%s", self._compat_error)

    async def _upload_one(
        self,
        uploader: Any,
        file: Any,
        checkpoint: dict[str, Any] | None,
        *,
        rapid_only: bool,
        uploads_svc: Any,
        db_engine: Any,
        library_cloud_repo: Any,
        jobs_svc: Any,
        i18n_stored: Any,
        dv: Any,
    ) -> None:
        assert file.id is not None
        path = Path(file.file_path)
        name = path.name
        async with db_engine.get_database().session() as session:
            started = await library_cloud_repo.LibraryCloudRepository(session).start_upload(
                file, account_id=uploader.folder.account_id, folder_id=uploader.folder.id or 0
            )
        if started is None:
            await uploader.progress("cloud.upload.queued")
            raise jobs_svc.JobRetry(
                **i18n_stored.stored_fields("cloud.upload.queued"),
                delay_seconds=60,
            )
        await uploader.progress("cloud.upload.hashing", name=name)
        fingerprint, seen_stat = await uploads_svc.fingerprint_for(file)
        await uploader.context.raise_if_cancelled()
        relative = uploads_svc.remote_dir_for(uploader.library, file.file_path)
        dir_id = await uploader.dir_id(relative)
        resume = checkpoint if checkpoint and checkpoint.get("file_id") == file.id else None
        state = resume.get("state") if resume else None
        step = await uploader.call(
            "begin_upload",
            dir_id=dir_id,
            name=name,
            fingerprint=fingerprint,
            state=state,
            range_data=None,
        )
        while step.need_range is not None:
            offset, length = step.need_range
            if (
                length <= 0
                or length > uploads_svc.MAX_CHALLENGE_BYTES
                or offset + length > fingerprint.size
            ):
                raise uploads_svc.keyed(
                    dv.ApiChanged,
                    "errors.drives.rangeInvalid",
                    range=f"{offset}+{length}",
                )
            data = await asyncio.to_thread(uploads_svc.read_range, path, offset, length)
            step = await uploader.call(
                "begin_upload",
                dir_id=dir_id,
                name=name,
                fingerprint=fingerprint,
                state=step.state,
                range_data=data,
            )
        remote = step.file
        if remote is not None:
            if resume is None:
                uploader.rapid += 1
                self._stats["rapid_hits"] += 1
        else:
            if rapid_only:
                raise _DeferredSlowUpload()
            remote = await uploader._send_parts(file, path, fingerprint, step, seen_stat)
        await uploader._verify(file, remote, fingerprint, relative, name)

    async def _has_other_unswept_queued(
        self,
        library_id: int,
        *,
        uploads_svc: Any,
        db_engine: Any,
        job_model: Any,
    ) -> bool:
        from sqlmodel import select

        async with db_engine.get_database().session() as session:
            rows = (
                await session.execute(
                    select(job_model.Job.input_data).where(
                        job_model.Job.job_type == uploads_svc.JOB_TYPE,
                        job_model.Job.status == job_model.JobStatus.QUEUED,
                    )
                )
            ).scalars().all()
        for data in rows:
            if isinstance(data, dict) and data.get("library_id") is not None:
                other_id = int(data["library_id"])
                if other_id != library_id and other_id not in self._rapid_swept_libraries:
                    return True
        return False

    async def _run_rapid_first_job(
        self,
        context: Any,
        input_data: dict[str, object],
    ) -> dict[str, object]:
        (
            jobs_svc,
            uploads_svc,
            db_engine,
            db_base,
            (job_model, library_model, drive_account_repo, library_cloud_repo),
            (i18n_stored, drive_registry),
            dv,
        ) = self._resolve_modules()

        self._stats["runs"] += 1
        library_id = int(input_data["library_id"])  # type: ignore[arg-type]
        async with db_engine.get_database().session() as session:
            library = await session.get(library_model.Library, library_id)
            folder = await library_cloud_repo.LibraryCloudRepository(session).primary_folder(
                library_id
            )
            account = (
                await drive_account_repo.DriveAccountRepository(session).get(folder.account_id)
                if folder
                else None
            )
        if library is None or folder is None or account is None:
            return i18n_stored.stored_fields("cloud.upload.nothingToUpload")

        uploader = uploads_svc._Uploader(context, library, folder, account.name)
        details = (await context.current_progress()).get("details") or {}
        checkpoint = details.get("checkpoint") if isinstance(details, dict) else None
        uploader.done = int(details.get("done") or 0) if isinstance(details, dict) else 0
        uploader.rapid = int(details.get("rapid") or 0) if isinstance(details, dict) else 0

        skipped: set[int] = set()
        saved_checkpoint = checkpoint
        deferred_slow: set[int] = set()
        if saved_checkpoint and saved_checkpoint.get("file_id") is not None:
            deferred_slow.add(int(saved_checkpoint["file_id"]))
        rapid_phase = True

        while True:
            await context.raise_if_cancelled()
            async with db_engine.get_database().session() as session:
                candidates = await library_cloud_repo.LibraryCloudRepository(
                    session
                ).upload_candidates(
                    library_id,
                    retry_failed_before=db_base.utcnow() - uploads_svc.RETRY_FAILED_AFTER,
                )
            candidates = [f for f in candidates if f.id not in skipped]
            if not candidates:
                self._rapid_swept_libraries.discard(library_id)
                break

            uploader.total = uploader.done + len(candidates)

            if rapid_phase:
                rapid_candidates = [f for f in candidates if f.id not in deferred_slow]
                if not rapid_candidates:
                    self._rapid_swept_libraries.add(library_id)
                    if deferred_slow and await self._has_other_unswept_queued(
                        library_id,
                        uploads_svc=uploads_svc,
                        db_engine=db_engine,
                        job_model=job_model,
                    ):
                        self._stats["cross_library_yields"] += 1
                        self._log.info(
                            "库 #%s 秒传扫描完成（rapid=%d），延后 %d 个慢传文件让其他库先秒传",
                            library_id,
                            uploader.rapid,
                            len(deferred_slow),
                        )
                        synced = await uploads_svc._sync_sidecars(context, uploader)

                        async def _requeue_later(lid: int, up_mod: Any) -> None:
                            await asyncio.sleep(REQUEUE_DELAY_SECONDS)
                            try:
                                await up_mod.enqueue(lid, origin="system")
                            except Exception:  # noqa: BLE001
                                self._log.exception(
                                    "延后重排库 %s 慢传任务失败（巡检将兜底）", lid
                                )

                        asyncio.create_task(_requeue_later(library_id, uploads_svc))
                        return {
                            **i18n_stored.stored_fields(
                                "cloud.upload.done",
                                done=uploader.done,
                                rapid=uploader.rapid,
                                failed=uploader.failed,
                            ),
                            "uploaded": uploader.done,
                            "rapid": uploader.rapid,
                            "failed": uploader.failed,
                            "sidecars": synced,
                            "deferred_slow": len(deferred_slow),
                        }
                    rapid_phase = False
                    checkpoint = saved_checkpoint
                    continue
                file = rapid_candidates[0]
                file_checkpoint = None
            else:
                file = next(
                    (f for f in candidates if checkpoint and f.id == checkpoint.get("file_id")),
                    candidates[0],
                )
                file_checkpoint = checkpoint

            assert file.id is not None
            try:
                await self._upload_one(
                    uploader,
                    file,
                    file_checkpoint,
                    rapid_only=rapid_phase,
                    uploads_svc=uploads_svc,
                    db_engine=db_engine,
                    library_cloud_repo=library_cloud_repo,
                    jobs_svc=jobs_svc,
                    i18n_stored=i18n_stored,
                    dv=dv,
                )
                uploader.done += 1
                from movieclaw_api.services.drives import release

                reason = await release.try_release(file.id)
                if reason is not None:
                    self._log.debug(
                        "文件 #%s 先不腾空本地：%s", file.id, reason
                    )
            except _DeferredSlowUpload:
                deferred_slow.add(file.id)
                self._stats["deferred_slow_events"] += 1
                self._log.info("文件 #%s 未命中秒传，先延后到慢传阶段", file.id)
            except uploads_svc.LocalChanged as exc:
                skipped.add(file.id)
                uploader.failed += 1
                async with db_engine.get_database().session() as session:
                    await library_cloud_repo.LibraryCloudRepository(session).fail_upload(
                        file.id, str(exc), exc.ref
                    )
                self._log.info("文件 #%s 这次不上传：%s", file.id, exc)
            except dv.Conflict as exc:
                skipped.add(file.id)
                uploader.failed += 1
                await uploads_svc._fail(
                    file.id,
                    "cloud.upload.conflict",
                    reason=uploads_svc.error_reference(exc),
                )
            except OSError as exc:
                skipped.add(file.id)
                uploader.failed += 1
                await uploads_svc._fail(
                    file.id, "cloud.upload.localUnreadable", reason=str(exc)
                )
            except drive_registry.BackendUnavailable as exc:
                raise jobs_svc.JobRetry(str(exc), delay_seconds=300) from exc
            except dv.DriveError as exc:
                raise uploads_svc._drive_error_to_job(exc, uploader.account_name) from exc

            if not rapid_phase:
                checkpoint = None
                saved_checkpoint = None
            await uploader.progress(
                "cloud.upload.progress", done=uploader.done, rapid=uploader.rapid
            )

        synced = await uploads_svc._sync_sidecars(context, uploader)
        return {
            **i18n_stored.stored_fields(
                "cloud.upload.done",
                done=uploader.done,
                rapid=uploader.rapid,
                failed=uploader.failed,
            ),
            "uploaded": uploader.done,
            "rapid": uploader.rapid,
            "failed": uploader.failed,
            "sidecars": synced,
        }

    def set_enabled(self, enabled: bool) -> dict[str, Any]:
        if not self._compatible and not self._native_supported:
            self._capture_originals()
        if not self._compatible:
            self._applied = False
            return self.snapshot(desired_enabled=enabled)

        try:
            jobs_svc, uploads_svc, *_ = self._resolve_modules()
            if enabled:
                orig_resolve = self._orig_resolve
                job_type_target = uploads_svc.JOB_TYPE
                handler_fn = self._run_rapid_first_job

                def _wrapped_resolve(job_type: str) -> Any:
                    reg = orig_resolve(job_type)
                    if reg is None or job_type != job_type_target or not self._applied:
                        return reg
                    return dataclasses.replace(reg, handler=handler_fn)

                self._applied = True
                jobs_svc.resolve_job_handler = _wrapped_resolve
                uploads_svc.run_upload_job = handler_fn
                self._log.info("内嵌网盘秒传优先已开启：drive.upload 切换为「秒传优先 + 跨库让路」")
            else:
                self._applied = False
                if self._orig_resolve is not None:
                    jobs_svc.resolve_job_handler = self._orig_resolve
                if self._orig_run_upload_job is not None:
                    uploads_svc.run_upload_job = self._orig_run_upload_job
                self._log.info("内嵌网盘秒传优先已关闭：恢复 MovieClaw 原生上传顺序")
        except Exception as exc:  # noqa: BLE001
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            self._applied = False
            self._log.warning("内嵌网盘秒传优先切换失败，已安全降级：%s", self._compat_error)
        return self.snapshot(desired_enabled=enabled)

    def reset_swept(self) -> int:
        count = len(self._rapid_swept_libraries)
        self._rapid_swept_libraries.clear()
        return count

    def restore(self) -> None:
        if self._applied:
            self.set_enabled(False)

    def snapshot(self, desired_enabled: bool) -> dict[str, Any]:
        return {
            "version": RAPID_FIRST_VERSION,
            "builtin": True,
            "enabled": bool(desired_enabled),
            "applied": bool(self._applied),
            "compatible": bool(self._compatible),
            "native_supported": bool(self._native_supported),
            "compat_error": self._compat_error,
            "rapid_swept_libraries": sorted(self._rapid_swept_libraries),
            "stats": dict(self._stats),
        }


class JellyfinVideoAsMovieController:
    """In-memory reversible toggle for Jellyfin (video, local) -> (movies, Movie)."""

    def __init__(self, log: Optional[logging.Logger] = None) -> None:
        self._log = log or logging.getLogger("yunpan-sub.jellyfin_video_as_movie")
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
        if not isinstance(profiles, dict) or _VIDEO_LOCAL_KEY not in profiles:
            raise RuntimeError("未找到 library.profile.PROFILES[('video', 'local')]")
        if not isinstance(item_types, dict) or "video" not in item_types:
            raise RuntimeError("未找到 movieclaw_jellyfin.catalog._ITEM_TYPES['video']")
        return profiles, item_types

    def _capture_originals(self) -> None:
        try:
            profiles, item_types = self._resolve_targets()
            if self._orig_profile is None:
                self._orig_profile = profiles[_VIDEO_LOCAL_KEY]
            if self._orig_item_type is None:
                self._orig_item_type = item_types["video"]
            self._compatible = True
            self._compat_error = ""
        except Exception as exc:  # noqa: BLE001
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            self._log.debug("内嵌爆米花适配兼容检测未通过，安全降级：%s", self._compat_error)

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
                profiles[_VIDEO_LOCAL_KEY] = patched
                item_types["video"] = "Movie"
                self._applied = True
                self._log.info(
                    "内嵌其他库适配爆米花已开启：('video','local') → movies / Movie（内部 scraped=%s）",
                    getattr(patched, "scraped", None),
                )
            else:
                profiles[_VIDEO_LOCAL_KEY] = self._orig_profile
                item_types["video"] = self._orig_item_type or "Video"
                self._applied = False
                self._log.info("内嵌其他库适配爆米花已关闭：恢复为 homevideos / Video")
        except Exception as exc:  # noqa: BLE001
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            self._applied = False
            self._log.warning("内嵌爆米花适配切换失败，已安全降级：%s", self._compat_error)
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
            prof = profiles[_VIDEO_LOCAL_KEY]
            current_collection = getattr(prof, "jellyfin_collection", None)
            current_jellyfin_type = getattr(prof, "jellyfin_type", None)
            scraped = getattr(prof, "scraped", None)
            current_item_type = item_types.get("video")
        except Exception:
            pass
        return {
            "version": JELLYFIN_ADAPTER_VERSION,
            "builtin": True,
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


class EnhancementManager:
    """Persists toggle preferences in plugin_data and coordinates both inline controllers."""

    def __init__(self, store: Any, log: Optional[logging.Logger] = None) -> None:
        self._store = store
        self._log = log or logging.getLogger("yunpan-sub.enhancements")
        self.rapid = RapidFirstController(log=self._log)
        self.jellyfin = JellyfinVideoAsMovieController(log=self._log)
        self._lock = asyncio.Lock()

    async def _load_prefs(self) -> Dict[str, bool]:
        raw = await self._store.get(KEY_ENHANCEMENTS, default=None)
        if isinstance(raw, dict):
            return {
                "drive_rapid_first": bool(raw.get("drive_rapid_first", True)),
                "jellyfin_video_as_movie": bool(raw.get("jellyfin_video_as_movie", True)),
            }
        return {"drive_rapid_first": True, "jellyfin_video_as_movie": True}

    async def _save_prefs(self, prefs: Dict[str, bool]) -> None:
        await self._store.set(
            KEY_ENHANCEMENTS,
            {
                "drive_rapid_first": bool(prefs.get("drive_rapid_first", True)),
                "jellyfin_video_as_movie": bool(prefs.get("jellyfin_video_as_movie", True)),
            },
            secret=False,
        )

    async def startup(self) -> Dict[str, Any]:
        async with self._lock:
            raw = await self._store.get(KEY_ENHANCEMENTS, default=None)
            prefs = await self._load_prefs()
            if not isinstance(raw, dict):
                try:
                    await self._save_prefs(prefs)
                except Exception as exc:  # noqa: BLE001
                    self._log.warning("写入内嵌增强默认开关失败：%s", exc)
            rapid_snap = self.rapid.set_enabled(prefs["drive_rapid_first"])
            jf_snap = self.jellyfin.set_enabled(prefs["jellyfin_video_as_movie"])
            return {
                "drive_rapid_first": rapid_snap,
                "jellyfin_video_as_movie": jf_snap,
            }

    def shutdown(self) -> None:
        try:
            self.rapid.restore()
        except Exception:  # noqa: BLE001
            pass
        try:
            self.jellyfin.restore()
        except Exception:  # noqa: BLE001
            pass

    async def status_rapid(self) -> Dict[str, Any]:
        prefs = await self._load_prefs()
        return self.rapid.snapshot(desired_enabled=prefs["drive_rapid_first"])

    async def toggle_rapid(self, enabled: bool) -> Dict[str, Any]:
        async with self._lock:
            prefs = await self._load_prefs()
            prefs["drive_rapid_first"] = bool(enabled)
            await self._save_prefs(prefs)
            return self.rapid.set_enabled(bool(enabled))

    async def reset_rapid_swept(self) -> Dict[str, Any]:
        async with self._lock:
            cleared = self.rapid.reset_swept()
            prefs = await self._load_prefs()
            snap = self.rapid.snapshot(desired_enabled=prefs["drive_rapid_first"])
            snap["cleared"] = cleared
            return snap

    async def status_jellyfin(self) -> Dict[str, Any]:
        prefs = await self._load_prefs()
        return self.jellyfin.snapshot(desired_enabled=prefs["jellyfin_video_as_movie"])

    async def toggle_jellyfin(self, enabled: bool) -> Dict[str, Any]:
        async with self._lock:
            prefs = await self._load_prefs()
            prefs["jellyfin_video_as_movie"] = bool(enabled)
            await self._save_prefs(prefs)
            return self.jellyfin.set_enabled(bool(enabled))

    async def status_all(self) -> Dict[str, Any]:
        prefs = await self._load_prefs()
        return {
            "drive_rapid_first": self.rapid.snapshot(desired_enabled=prefs["drive_rapid_first"]),
            "jellyfin_video_as_movie": self.jellyfin.snapshot(desired_enabled=prefs["jellyfin_video_as_movie"]),
        }
