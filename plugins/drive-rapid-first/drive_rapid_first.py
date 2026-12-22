"""MovieClaw inline plugin: rapid-upload-first scheduling with cross-library yield.

Keeps MovieClaw core files 100% stock and survives in-app upgrades:
- Wraps `movieclaw_api.services.jobs.resolve_job_handler` for `drive.upload` in memory.
- Phase 1 (rapid_only): fingerprints + calls `begin_upload` (+ challenge loop) for all
  candidates in the library; rapid hits verify & release local immediately, while
  non-rapid files (and pre-existing slow checkpoints) are deferred to Phase 2.
- Cross-library yield: when a library completes Phase 1 and still has deferred slow
  files, if any other queued `drive.upload` job has not yet completed Phase 1 in this
  cycle, it syncs sidecars for rapid-uploaded files, returns cleanly, and schedules a
  short delayed re-enqueue to the tail of the queue.
- Reversible: toggling off or unloading restores the exact original handler.
- Upgrade-safe: verifies required symbols before applying; safely degrades to official
  behavior if upstream internals change or if upstream adds native rapid-first support.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import logging
from pathlib import Path, PurePath
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

try:
    from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_ROUTES
    from movieclaw_sdk import plugin
except ImportError:  # pragma: no cover -- allows importing helpers in offline unit tests
    PLUGIN_DATA = None
    PLUGIN_ROUTES = None
    plugin = None

VERSION = "1.0.0"
STATE_KEY = "enabled"
REQUEUE_DELAY_SECONDS = 3.0

logger = logging.getLogger("movieclaw.plugin.drive_rapid_first")


class _DeferredSlowUpload(Exception):
    """未命中秒传、需走分片实传：先延后，优先把所有能秒传的文件传完。"""


class _RapidFirstController:
    """In-memory reversible controller for rapid-first `drive.upload` scheduling."""

    def __init__(self) -> None:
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
                self._compat_error = "宿主当前版本已自带秒传优先逻辑，插件自动退让"
                logger.info("drive-rapid-first 检测到宿主已原生支持秒传优先，自动退让")
            else:
                self._compatible = True
                self._compat_error = ""
        except Exception as exc:  # noqa: BLE001 -- defensive degradation across upgrades
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            logger.warning("drive-rapid-first 兼容检测未通过，已安全降级：%s", self._compat_error)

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
                        logger.info(
                            "库「%s」秒传扫描完成（rapid=%d），延后 %d 个慢传文件让其他库先秒传",
                            library.name,
                            uploader.rapid,
                            len(deferred_slow),
                        )
                        synced = await uploads_svc._sync_sidecars(context, uploader)

                        async def _requeue_later(lid: int, up_mod: Any) -> None:
                            await asyncio.sleep(REQUEUE_DELAY_SECONDS)
                            try:
                                await up_mod.enqueue(lid, origin="system")
                            except Exception:  # noqa: BLE001
                                logger.exception(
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
                    logger.debug(
                        "「%s」先不腾空本地：%s", PurePath(file.file_path).name, reason
                    )
            except _DeferredSlowUpload:
                deferred_slow.add(file.id)
                self._stats["deferred_slow_events"] += 1
                logger.info(
                    "「%s」未命中秒传，先延后到慢传阶段", PurePath(file.file_path).name
                )
            except uploads_svc.LocalChanged as exc:
                skipped.add(file.id)
                uploader.failed += 1
                async with db_engine.get_database().session() as session:
                    await library_cloud_repo.LibraryCloudRepository(session).fail_upload(
                        file.id, str(exc), exc.ref
                    )
                logger.info("「%s」这次不上传：%s", PurePath(file.file_path).name, exc)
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
                logger.info("drive-rapid-first 已开启：drive.upload 切换为「秒传优先 + 跨库让路」")
            else:
                self._applied = False
                if self._orig_resolve is not None:
                    jobs_svc.resolve_job_handler = self._orig_resolve
                if self._orig_run_upload_job is not None:
                    uploads_svc.run_upload_job = self._orig_run_upload_job
                logger.info("drive-rapid-first 已关闭：恢复 MovieClaw 原生上传顺序")
        except Exception as exc:  # noqa: BLE001
            self._compatible = False
            self._compat_error = f"{type(exc).__name__}: {exc}"
            self._applied = False
            logger.warning("drive-rapid-first 切换失败，已安全降级：%s", self._compat_error)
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
            "version": VERSION,
            "enabled": bool(desired_enabled),
            "applied": bool(self._applied),
            "compatible": bool(self._compatible),
            "native_supported": bool(self._native_supported),
            "compat_error": self._compat_error,
            "rapid_swept_libraries": sorted(self._rapid_swept_libraries),
            "stats": dict(self._stats),
        }


class TogglePayload(BaseModel):
    enabled: bool


_controller = _RapidFirstController()


if plugin is not None:

    @plugin(
        "drive-rapid-first",
        title="网盘秒传优先",
        inject=(PLUGIN_ROUTES, PLUGIN_DATA),
        reloadable=True,
        disableable=True,
    )
    async def apply(ctx: Any) -> None:
        store = ctx.use(PLUGIN_DATA).scoped(ctx)
        saved = await store.get(STATE_KEY, default=None)
        if saved is None:
            desired = True
            try:
                await store.set(STATE_KEY, True)
            except Exception as exc:  # noqa: BLE001
                logger.warning("drive-rapid-first 写入默认状态失败：%s", exc)
        else:
            desired = bool(saved)

        _controller.set_enabled(desired)
        ctx.effect(_controller.restore, label="restore-drive-upload-handler")

        admin = APIRouter()

        @admin.get(
            "/status",
            operation_id="plugins.drive-rapid-first.status",
            summary="查看网盘秒传优先插件状态与统计",
        )
        async def get_status() -> dict[str, Any]:
            val = await store.get(STATE_KEY, default=True)
            return _controller.snapshot(desired_enabled=bool(val))

        @admin.post(
            "/toggle",
            operation_id="plugins.drive-rapid-first.toggle",
            summary="一键开启或关闭网盘秒传优先策略",
        )
        async def toggle(body: TogglePayload) -> dict[str, Any]:
            enabled = bool(body.enabled)
            await store.set(STATE_KEY, enabled)
            return _controller.set_enabled(enabled)

        @admin.post(
            "/reset-swept",
            operation_id="plugins.drive-rapid-first.reset-swept",
            summary="清空本轮已扫秒传库缓存（下次立即重新优先秒传）",
        )
        async def reset_swept() -> dict[str, Any]:
            cleared = _controller.reset_swept()
            val = await store.get(STATE_KEY, default=True)
            snap = _controller.snapshot(desired_enabled=bool(val))
            snap["cleared"] = cleared
            return snap

        routes = ctx.use(PLUGIN_ROUTES)
        routes.mount(ctx, admin, zone="admin")
