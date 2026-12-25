"""Cloud baseline, staging, media selection, cleanup and read-only plans."""
import asyncio
import hashlib
import json
import posixpath
import re
import time
import uuid
import httpx
from typing import Any, Dict, List, Optional
from p115_strm.sync_engine import start_targeted_scan
from .models import PublicError
from providers import ResourceHit, safe_error
from providers.re0 import budget
from cd2_client import (
    CONFLICT_OVERWRITE, CONFLICT_SKIP, CD2File, OFFLINE_ERROR, OFFLINE_FINISHED, CD2Client, CD2Error,
    normalize_cd2_path, validate_safe_delete_path,
)
from yunpan_sources import (
    AD_KEYWORDS, SUBTITLE_EXTS, VIDEO_EXTS, Candidate, check_115_share_snap, contains_other_season,
    extract_candidates_from_text, format_target_filename, is_ad_or_archive, is_special_episode,
    parse_season_episode, receive_115_share_via_cookie, score_media_quality, parse_115_share_code,
)
from .models import SNAPSHOT_COOLDOWN_SECONDS, PluginSettings
from .routing import _same_115_mount
from .diagnostics import message
from .episodes import PROVIDERS


class TransferMixin:
    _share_snap = staticmethod(check_115_share_snap)

    # ------------------------------------------------------------------
    # Cloud Baseline & Ingestion (Multi-season safe + Optional best_version upgrade)
    # ------------------------------------------------------------------

    async def _scan_cloud_baseline(
        self,
        cd2: CD2Client,
        cd2_entry_path: str,
        kind: str,
        default_season: int,
        settings: PluginSettings,
        *, strict=False,
    ) -> Dict[str, Dict[str, Any]]:
        """Inspect existing landed files on CD2 under ``cd2_entry_path`` to avoid redundant transfers."""
        baseline: Dict[str, Dict[str, Any]] = {}
        try:
            exists = await cd2.find_file_by_path(cd2_entry_path)
            if not exists:
                return baseline
            existing_files = await cd2.walk_files(cd2_entry_path, max_depth=2)
        except Exception:
            if strict:
                raise
            return baseline

        for ef in existing_files:
            ext = posixpath.splitext(ef.name)[1].lower()
            if ext not in VIDEO_EXTS:
                continue
            _, sc, _ = score_media_quality(
                ef.name,
                ef.size,
                prefer_resolution=settings.prefer_resolution,
                prefer_source=settings.prefer_source,
                prefer_chinese_sub=settings.prefer_chinese_sub,
            )
            if kind == "tv":
                parsed = parse_season_episode(ef.full_path, default_season=default_season)
                if not parsed:
                    continue
                s_num, e_num = parsed
                key = f"S{s_num:02d}E{e_num:02d}"
            else:
                key = "MOVIE"
            cur = baseline.get(key)
            if cur is None or (sc, ef.size) > (cur["score"], cur["size"]):
                baseline[key] = {"path": ef.full_path, "size": ef.size, "score": sc, "name": ef.name}
        return baseline

    @staticmethod
    async def _verified(cd2, path, size):
        target = await cd2.find_file_by_path(path)
        return (size > 0 and target and not target.is_directory and
                target.full_path == path and target.size == size)

    async def _cleanup_verified(self, cd2, sub, staging, entry, checks, settings, diag):
        root = normalize_cd2_path(settings.staging_root)
        try:
            validate_safe_delete_path(staging, root)
            if (posixpath.dirname(staging) != root or
                    not re.fullmatch(re.escape(sub["id"]) + r"_(?:off_)?[a-f0-9]{32}", posixpath.basename(staging)) or
                    posixpath.commonpath([root, entry]) in (root, entry)):
                return
            for source, dest, size in checks:
                if (not normalize_cd2_path(source).startswith(staging + "/") or
                        not normalize_cd2_path(dest).startswith(entry + "/") or
                        not await self._verified(cd2, dest, size) or await cd2.find_file_by_path(source)):
                    return
            permanent = settings.staging_cleanup_mode == "permanent_after_verify"
            if not permanent:
                children = await cd2.get_sub_files(staging, force_refresh=True)
                if children != []:
                    return
            await cd2.safe_delete_staging(staging, root, permanent=permanent)
            diag["staging_cleaned"] = 1
        except Exception:
            self.log.warning("暂存校验或清理失败，保留目录供核查")

    async def _commit_staging(self, cd2, sub, staging_dir, target_info, settings, **options):
        # Two subscriptions can route to the same title directory. Keep its live
        # inventory scan, replacement and cleanup together, even across subscriptions.
        destination = normalize_cd2_path(target_info['cd2_entry_path']).casefold()
        async with self._destination_locks.setdefault(destination, asyncio.Lock()):
            return await self._ingest_staging_files(cd2, sub, staging_dir, target_info, settings, **options)

    async def _ingest_staging_files(
        self,
        cd2: CD2Client,
        sub: Dict[str, Any],
        staging_dir: str,
        target_info: Dict[str, Any],
        settings: PluginSettings,
        *,
        stats: Optional[Dict[str, int]] = None,
        remaining_quota: Optional[int] = None,
        preview=None,
        source="",
    ) -> List[str]:
        """Inspect staging dir, filter ads/archives/specials/other-season, diff against cloud baseline,
        optionally upgrade (best_version), rename & move into dynamic per-season dirs."""
        diag = stats if stats is not None else {}

        def _bump(key: str, n: int = 1) -> None:
            diag[key] = diag.get(key, 0) + n

        if preview is None:
            validate_safe_delete_path(staging_dir, settings.staging_root)
        all_files = preview["files"] if preview is not None else await cd2.walk_files(staging_dir)
        kind = sub.get("kind", "tv")
        default_season = int(sub.get("season") or 1)
        allow_multi_season = bool(sub.get("allow_multi_season", False))
        best_version = bool(sub.get("best_version", False))
        filter_specials = settings.filter_specials if sub.get("filter_specials") is None else bool(sub.get("filter_specials"))

        landed_eps = set(sub.get("landed_episodes") or [])
        landed_keys = set(sub.get("landed_files") or [])
        ep_scores: Dict[str, Dict[str, Any]] = dict(sub.get("episode_scores") or {})

        videos = []
        subtitles = []
        for f in all_files:
            ext = posixpath.splitext(f.name)[1].lower()
            relative = f.full_path.removeprefix(staging_dir + "/").lower()
            if any(k in relative for k in AD_KEYWORDS):
                _bump("ad_or_small")
                continue
            if ext in SUBTITLE_EXTS:
                if not (filter_specials and is_special_episode(f.name)):
                    subtitles.append(f)
                continue
            if any(k and k.lower() in f.name.lower() for k in sub.get("exclude_keywords") or []):
                _bump("exclude_keyword")
                continue
            if is_ad_or_archive(f.name, f.size, kind=kind):
                _bump("ad_or_small")
                continue
            if kind == "tv" and filter_specials and is_special_episode(f.name):
                _bump("special_filtered")
                continue
            if ext in VIDEO_EXTS:
                videos.append(f)

        # Empty staging can still be syncing. A nonempty, fully filtered batch
        # must nevertheless run completion checks (e.g. only extras remain).
        if not all_files:
            _bump("empty_staging")
            return []

        cd2_entry_path = target_info["cd2_entry_path"]
        if preview is None and not _same_115_mount(staging_dir, cd2_entry_path):
            raise CD2Error(
                "暂存目录与目标库不在同一个 CD2 挂载根下，拒绝跨云移动"
            )

        # Scan real 115 target directory baseline before moving (prevents duplicate transfer!)
        cloud_baseline = (preview["cloud"] if preview is not None else await self._scan_cloud_baseline(
            cd2, cd2_entry_path, kind, default_season, settings, strict=True))
        if kind == "tv":
            for ep_tag, info in cloud_baseline.items():
                landed_eps.add(ep_tag)
                if ep_tag not in ep_scores:
                    ep_scores[ep_tag] = info
        elif "MOVIE" in cloud_baseline and "MOVIE" not in ep_scores:
            ep_scores["MOVIE"] = cloud_baseline["MOVIE"]

        # For movies: reject obvious multi-episode TV packs, then pick highest quality single best video
        if kind == "movie":
            ep_tags = {
                parse_season_episode(vf.full_path, default_season=1)
                for vf in videos
            }
            ep_tags.discard(None)
            if len(ep_tags) >= 2:
                _bump("series_excluded_for_movie")
                self.log.info("电影模式检测到多集剧集包（%d 集），已拦截防串片", len(ep_tags))
                if preview is None and settings.staging_cleanup_mode == "permanent_after_verify":
                    await self._cleanup_verified(cd2, sub, staging_dir, cd2_entry_path, [], settings, diag)
                return []
            scored_movies = []
            for vf in videos:
                ok_q, q_score, _ = score_media_quality(
                    vf.name,
                    vf.size,
                    prefer_resolution=settings.prefer_resolution,
                    prefer_source=settings.prefer_source,
                    prefer_chinese_sub=settings.prefer_chinese_sub,
                )
                if ok_q:
                    scored_movies.append((q_score, vf.size, vf))
            scored_movies.sort(key=lambda x: (x[0], x[1]), reverse=True)
            videos = [scored_movies[0][2]] if scored_movies else []

        if kind == "tv":
            videos.sort(key=lambda f: (score_media_quality(f.name, f.size,
                prefer_resolution=settings.prefer_resolution, prefer_source=settings.prefer_source,
                prefer_chinese_sub=settings.prefer_chinese_sub)[1], f.size), reverse=True)
        selected = set(sub.get("target_episodes") or [])
        total = int(sub.get("total_episodes") or 0)
        checks = []
        threshold_bytes = int(settings.upgrade_size_threshold_mb) * 1024 * 1024
        quota = remaining_quota if remaining_quota is not None else int(settings.max_transfer_per_sync)

        # Group files by their actual target destination folder (dynamic Season XX for multi-season!)
        renames: List[tuple] = []
        moves_by_dest: Dict[tuple, List[str]] = {}
        old_files_to_delete: List[tuple] = []
        newly_landed_labels: List[str] = []
        newly_eps: List[str] = []
        newly_keys: List[str] = []
        planned_ep_tags: set[str] = set()

        partial = False
        for vf in videos:
            ext = posixpath.splitext(vf.name)[1].lower()
            file_key = f"{vf.name}:{vf.size}"
            _, new_score, specs = score_media_quality(
                vf.name,
                vf.size,
                prefer_resolution=settings.prefer_resolution,
                prefer_source=settings.prefer_source,
                prefer_chinese_sub=settings.prefer_chinese_sub,
            )

            is_upgrade = False
            old_path_to_remove = ""

            if kind == "tv":
                parsed = parse_season_episode(vf.full_path, default_season=default_season)
                if not parsed:
                    _bump("unparsed_episode")
                    continue
                s_num, e_num = parsed
                if (s_num == 0 or e_num == 0) and filter_specials:
                    _bump("special_filtered")
                    continue
                if not allow_multi_season and (s_num != default_season or contains_other_season(vf.full_path, default_season)):
                    _bump("other_season")
                    continue
                ep_tag = f"S{s_num:02d}E{e_num:02d}"
                if ((selected and (s_num != default_season or e_num not in selected)) or
                        (s_num == default_season and total > 0 and e_num > total)):
                    _bump("outside_target")
                    continue
                if ep_tag in planned_ep_tags:
                    continue

                existing = ep_tag in landed_eps
            else:
                ep_tag = "MOVIE"
                existing = bool(landed_keys) or ep_tag in cloud_baseline

            if existing:
                prev = ep_scores.get(ep_tag) or cloud_baseline.get(ep_tag) or {}
                cloud = cloud_baseline.get(ep_tag)
                if cloud and (prev.get("size"), prev.get("path")) != (cloud["size"], cloud["path"]):
                    prev = cloud
                old_score = int(prev.get("score") or 0)
                old_size = int(prev.get("size") or 0)
                better = new_score > old_score or (
                    new_score == old_score and vf.size > old_size > 0 and vf.size - old_size >= threshold_bytes
                )
                if not best_version or not prev or not better:
                    if preview is not None:
                        preview["conflicts"].append(dict(episode=ep_tag, score=new_score, previous_score=old_score,
                            size=vf.size, previous_size=old_size, action="skip"))
                    _bump("already_landed")
                    continue
                is_upgrade = True
                old_path_to_remove = str((cloud or {}).get("path") or "")

            # A full quota is only partial when another eligible file exists.
            if len(newly_landed_labels) >= quota:
                partial = True
                _bump("quota_skipped")
                break

            if kind == "tv":
                dest_dir = normalize_cd2_path(posixpath.join(cd2_entry_path, f"Season {s_num:02d}"))
                new_name = format_target_filename(
                    sub["title"], sub.get("year"), ext, kind="tv", season=s_num, episode=e_num
                )
                planned_ep_tags.add(ep_tag)
                newly_eps.append(ep_tag)
                label = ep_tag
            else:
                dest_dir = cd2_entry_path
                new_name = format_target_filename(sub["title"], sub.get("year"), ext, kind="movie")
                label = new_name
            newly_landed_labels.append(f"{label}(洗版)" if is_upgrade else label)
            ep_scores[ep_tag] = {
                "score": new_score,
                "specs": specs,
                "source": source if source in PROVIDERS else "",
                "size": vf.size,
                "name": new_name,
                "path": normalize_cd2_path(posixpath.join(dest_dir, new_name)),
            }

            if is_upgrade:
                _bump("upgraded")
                new_final_path = normalize_cd2_path(posixpath.join(dest_dir, new_name))
                if old_path_to_remove and normalize_cd2_path(old_path_to_remove) != new_final_path:
                    old_files_to_delete.append((old_path_to_remove, new_final_path, vf.size))
            group = (dest_dir, CONFLICT_OVERWRITE if is_upgrade else CONFLICT_SKIP)
            newly_keys.append(file_key)
            parent_dir = posixpath.dirname(vf.full_path)
            if vf.name != new_name:
                renames.append((vf.full_path, new_name))
                renamed_path = normalize_cd2_path(posixpath.join(parent_dir, new_name))
            else:
                renamed_path = vf.full_path
            moves_by_dest.setdefault(group, []).append(renamed_path)
            checks.append((renamed_path, ep_scores[ep_tag]["path"], vf.size))

            old_stem = posixpath.splitext(vf.name)[0].lower()
            new_stem = posixpath.splitext(new_name)[0]
            used = set()
            # Prefer exact stems when several subtitle releases have the same language.
            for sf in sorted(subtitles, key=lambda f: not f.name.lower().startswith(old_stem + ".")):
                if not allow_multi_season and (contains_other_season(sf.full_path, default_season) or
                        contains_other_season(posixpath.dirname(sf.full_path), default_season)):
                    continue
                stem, sub_ext = posixpath.splitext(sf.name.lower())
                same = stem == old_stem or stem.startswith(old_stem + ".")
                parsed = parse_season_episode(sf.full_path, default_season=default_season)
                if kind == "tv" and parsed:
                    same = parsed == (s_num, e_num)
                if not same:
                    continue
                lang = re.search(r"[._-]((?:zh|chs|cht|chi|en|eng|简中|繁中|sc|tc|scjp|tcjp|jpsc|jptc|gb|big5)"
                                 r"(?:[-.](?:cn|tw|hans|hant|eng))?)$", stem)
                suffix = ("." + lang[1] if lang else "") + sub_ext
                if suffix in used:
                    continue
                used.add(suffix)
                s_new_name = new_stem + suffix
                if sf.name != s_new_name:
                    renames.append((sf.full_path, s_new_name))
                src = posixpath.join(posixpath.dirname(sf.full_path), s_new_name)
                moves_by_dest[group].append(src)
                checks.append((src, posixpath.join(dest_dir, s_new_name), sf.size))
            if preview is not None:
                preview["plans"].append(dict(episode=ep_tag, path=ep_scores[ep_tag]["path"], size=vf.size,
                    subtitles=len(used), score=new_score, previous_score=old_score if existing else None,
                    previous_size=old_size if existing else None, action="upgrade" if is_upgrade else "add"))

        if preview is not None:
            return newly_landed_labels

        if renames:
            await cd2.rename_files(renames)

        # Move new files FIRST (safe atomic order: never delete old before new landed!)
        for (dest_dir, policy), src_paths in moves_by_dest.items():
            await cd2.ensure_folder(dest_dir)
            await cd2.move_files(src_paths, dest_dir, conflict_policy=policy)

        # After move succeeded, safely remove replaced old files (only when best_version upgraded)
        delete_fn = getattr(cd2, "delete_replaced_file", None)
        if callable(delete_fn):
            for old_p, path, size in old_files_to_delete:
                try:
                    if await self._verified(cd2, path, size):
                        await delete_fn(old_p, cd2_entry_path)
                except Exception as exc:
                    self.log.warning("洗版清理旧文件失败（新文件已入库）%s", safe_error(exc))

        if not partial and settings.staging_cleanup_mode != "keep_isolated":
            if checks or (all_files and settings.staging_cleanup_mode == "permanent_after_verify"):
                await self._cleanup_verified(cd2, sub, staging_dir, cd2_entry_path, checks, settings, diag)

        # Update landed state only after move succeeded
        sub["landed_episodes"] = sorted(landed_eps.union(newly_eps))
        sub["landed_files"] = sorted(landed_keys.union(newly_keys))
        sub["episode_scores"] = ep_scores
        sub["library_id"] = target_info["library_id"]

        # If best_version is ON, do not auto-complete so future polls can keep upgrading
        if not best_version and not partial:
            movie_present = kind == "movie" and (newly_keys or landed_keys or "MOVIE" in cloud_baseline)
            if (sub.get("mode") == "oneshot" and not selected) or movie_present:
                sub["status"] = "completed"
            elif kind == "tv" and (selected or total > 0) and all(
                f"S{default_season:02d}E{i:02d}" in sub["landed_episodes"]
                for i in (selected or range(1, total + 1))
            ):
                sub["status"] = "completed"

        if not moves_by_dest:
            return []
        self._notify_strm_archived('transfer')
        sub["last_landed_at"] = int(time.time())
        if isinstance(diag, dict):
            diag["landed_bytes"] = int(diag.get("landed_bytes") or 0) + sum(
                int(item[2] or 0) for item in checks if len(item) >= 3
            )

        # Trigger targeted MovieClaw scan (NEVER fall back to full library scan).
        # Retry once after a short delay when concurrent same-library scan returns 409.
        scan_body = (
            {"cloud_paths": [target_info["mc_entry_path"]]}
            if target_info.get("is_cloud_folder", True)
            else {"paths": [target_info["mc_entry_path"]]}
        )
        args = {"library_id": target_info["library_id"], "body": scan_body}
        if not await start_targeted_scan(self.ops, args, self._scan_retry_delay):
            self.log.warning("定向扫描触发失败（不影响已归档文件）")

        return newly_landed_labels

    async def _transfer_share_link(
        self,
        cd2: CD2Client,
        http: httpx.AsyncClient,
        sub: Dict[str, Any],
        share_url: str,
        password: str,
        target_info: Dict[str, Any],
        settings: PluginSettings,
        *,
        use_snap_precheck: bool = True,
        verify_snap_content: bool = False,
        source: str = "manual",
        stats: Optional[Dict[str, int]] = None,
        remaining_quota: Optional[int] = None,
    ) -> Dict[str, Any]:
        stats = stats if stats is not None else {}
        before = stats.get("quota_skipped", 0)
        empty_before = stats.get("empty_staging", 0)
        code, _ = parse_115_share_code(share_url)
        snap = None
        history = sub.setdefault("share_progress", {})
        previous = history.get(code, {})

        def progress():
            fields = [sub.get(k) for k in ("season", "total_episodes", "target_episodes", "landed_episodes", "landed_files",
                                            "include_keywords", "exclude_keywords", "best_version", "allow_multi_season")]
            return hashlib.sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()[:20]

        if use_snap_precheck or verify_snap_content:
            snap = await self._share_snap(http, share_url, password)
            if (code and snap.available and snap.fingerprint and not previous.get("pending")
                    and previous.get("fp") == snap.fingerprint and previous.get("progress") == progress()
                    and time.time() - previous.get("at", 0) < 86400):
                return {"changed": False, "landed": [], "reason": "share_unchanged"}

            if (code and verify_snap_content and not snap.available and not previous.get("pending")
                    and previous.get("cooldown_until", 0) > time.time() and previous.get("progress") == progress()):
                return {"changed": False, "landed": [], "reason": "snapshot_unavailable_cooldown"}

            # Defense 3: inspect real file/folder names inside 115 share BEFORE transferring!
            if verify_snap_content and snap.available and (snap.share_title or snap.file_names):
                snap_text = " ".join([snap.share_title, *snap.file_names[:20]]).strip()
                ok_snap, reason_snap, _ = self._match(sub, snap_text, snapshot=True, source=source)
                if not ok_snap:
                    if stats is not None:
                        stats["snap_rejected"] = stats.get("snap_rejected", 0) + 1
                        stats[reason_snap] = stats.get(reason_snap, 0) + 1
                    self.log.info("分享预检已拦截 (%s)", reason_snap)
                    return {"changed": False, "landed": [], "reason": f"snap_{reason_snap}"}

        staging_dir = normalize_cd2_path(posixpath.join(settings.staging_root, f"{sub['id']}_{uuid.uuid4().hex}"))
        validate_safe_delete_path(staging_dir, settings.staging_root)
        await cd2.ensure_folder(staging_dir)

        async def _transfer_via_cookie() -> None:
            staging_file = await cd2.find_file_by_path(staging_dir)
            target_cid = staging_file.id if staging_file else ""
            parts = [p for p in staging_dir.strip("/").split("/") if p]
            rel_path = "/" + "/".join(parts[1:]) if len(parts) > 1 else staging_dir
            async with httpx.AsyncClient(timeout=25.0, follow_redirects=False, trust_env=False) as c115:
                try:
                    await receive_115_share_via_cookie(
                        c115,
                        share_url,
                        password,
                        target_cid,
                        settings.cookie_115,
                        staging_rel_path=rel_path,
                    )
                except Exception as exc:
                    raise CD2Error("115 转存失败，请检查会话与分享状态") from None

        if settings.cookie_115.strip() and staging_dir.lower().startswith("/115open"):
            await _transfer_via_cookie()
        else:
            try:
                await cd2.add_shared_link(share_url, staging_dir, password)
            except CD2Error as exc:
                err_l = str(exc).lower()
                if "not supported" in err_l or "不支持此操作" in err_l or "status=12" in err_l:
                    if settings.cookie_115.strip():
                        await _transfer_via_cookie()
                    else:
                        raise CD2Error(
                            "CD2 的 /115open 不支持直接转存分享链接，请在「设置」填写可选 115 Cookie，或在 CD2 中改用普通 /115 挂载"
                        ) from exc
                else:
                    raise
        bytes_before = int(stats.get("landed_bytes") or 0)
        landed = await self._commit_staging(
            cd2, sub, staging_dir, target_info, settings, stats=stats, remaining_quota=remaining_quota, source=source
        )
        partial = stats.get("quota_skipped", 0) > before or stats.get("empty_staging", 0) > empty_before
        if code:
            if partial:
                history[code] = {"pending": True}
                sub["last_share_fp"] = ""
            elif snap and snap.available and snap.fingerprint:
                history[code] = dict(fp=snap.fingerprint, progress=progress(), at=int(time.time()))
                if use_snap_precheck:
                    sub["last_share_fp"] = snap.fingerprint
            elif verify_snap_content and snap and not snap.available and not landed:
                history[code] = dict(progress=progress(), cooldown_until=int(time.time()) + SNAPSHOT_COOLDOWN_SECONDS)
            else:
                history.pop(code, None)
            # Bound sub_* storage. Eviction triggers a fresh check, never a permanent skip.
            while len(history) > 80:
                disposable = next((k for k, v in history.items() if not v.get("pending")), None)
                if not disposable:
                    break
                del history[disposable]
        landed_bytes = max(0, int(stats.get("landed_bytes") or 0) - bytes_before)
        scan_target = {
            "library_id": target_info.get("library_id"),
            "mc_entry_path": target_info.get("mc_entry_path") or "",
            "is_cloud_folder": bool(target_info.get("is_cloud_folder", True)),
        }
        return {"changed": True, "landed": landed, "landed_bytes": landed_bytes, "scan_target": scan_target}

    async def _check_pending_offline(
        self,
        cd2: CD2Client,
        sub: Dict[str, Any],
        target_info: Dict[str, Any],
        settings: PluginSettings,
        *,
        stats: Optional[Dict[str, int]] = None,
    ) -> List[str]:
        pending = sub.get("pending_offline")
        if not pending or not isinstance(pending, dict):
            return []
        staging_dir = pending.get("staging_dir") or ""
        if not staging_dir:
            sub["pending_offline"] = None
            return []

        tasks = await cd2.list_offline_files(staging_dir, force_refresh=True)
        finished = bool(tasks) and all(t.status == OFFLINE_FINISHED for t in tasks)
        failed = bool(tasks) and all(t.status == OFFLINE_ERROR for t in tasks)

        if failed:
            sub["pending_offline"] = None
            return []

        if not finished and tasks:
            return []

        if not finished:
            settings = settings.model_copy(update={"staging_cleanup_mode": "keep_isolated"})
        landed = await self._commit_staging(cd2, sub, staging_dir, target_info, settings, stats=stats,
            source=str(pending.get("url", "")).partition(":")[0])
        if stats and stats.get("quota_skipped"):
            return landed
        if landed or finished:
            sub["pending_offline"] = None
        return landed

    async def dry_run(self, sub):
        cfg = await self.get_settings()
        sub = dict(sub)
        if sub.get("best_version") is None:
            sub["best_version"] = cfg.default_best_version
        http, own = await self._http()
        try:
            return await self._preview_chain(http, sub, cfg)
        except Exception as exc:
            raise PublicError(502, message(exc)) from None
        finally:
            if own:
                await http.aclose()

    async def _preview_chain(self, http, sub, cfg):
        target = await self.resolve_target_paths(sub, cfg, allow_missing_root=True)
        entry, season = target["cd2_entry_path"], int(sub.get("season") or 1)
        cloud, warnings, stats, plans, quotes, conflicts = {}, [], {}, [], [], []
        if target.get("warning"):
            warnings.append(target["warning"])
        if cfg.cd2_endpoint and cfg.cd2_token and entry:
            cd = self._make_cd2(cfg)
            try:
                async with asyncio.timeout(15):
                    cloud = await self._scan_cloud_baseline(cd, entry, sub["kind"], season, cfg, strict=True)
            except Exception:
                warnings.append("云端查重失败，以下仅参照订阅历史")
            finally:
                await cd.close()
        else:
            warnings.append("未配置 CD2 或目标库，仅参照订阅历史")
        search = sub.get("mode", "search") == "search"
        if sub.get("pending_offline"):
            warnings.append("存在未完成的离线任务，实际执行会先检查暂存结果")
        if search:
            query = dict(sub, readonly=True)
            hits = await self._discover_candidates(http, query, cfg)
            counts, errors = query["provider_counts"], query["provider_errors"]
        else:
            link = sub.get("share_url") or ""
            parsed = extract_candidates_from_text(link)
            hit = parsed[0] if parsed else Candidate("115", link)
            hits = [ResourceHit(hit.link_type, hit.url, sub.get("share_password") or hit.password, source="manual")]
            counts, errors = {"manual": 1}, {}
        ranked = []
        for hit in hits:
            if search:
                ok, reason, bonus = self._match(sub, hit.title, source=hit.source)
                good, score, specs = score_media_quality(hit.title, strict=not hit.url,
                    prefer_resolution=cfg.prefer_resolution, prefer_source=cfg.prefer_source,
                    prefer_chinese_sub=cfg.prefer_chinese_sub)
                if not ok or not good or (hit.source in ("re0", "nullbr") and not hit.title.strip()):
                    key = reason if not ok else "quality_or_title"
                    stats[key] = stats.get(key, 0) + 1
                    continue
                if not hit.url:
                    quotes.append(dict(source=hit.source, fee=hit.fee, points=hit.points, specs=specs,
                        gap_match=self._missing_for_resolution(sub, hit, set(cloud))))
                    continue
            else:
                bonus = score = 0
            ranked.append((hit.link_type != "115", -(bonus + score), hit))
        ranked.sort(key=lambda x: x[:2])
        if len(ranked) > 8:
            warnings.append("仅展开排名前 8 个可访问的候选")
        baseline_uncertain = bool(warnings)
        if quotes:
            warnings.append("待取链资源仅列出报价，未解锁，无法核验包内集数")
        deadline = time.monotonic() + 15
        for _, _, hit in ranked[:8]:
            if time.monotonic() >= deadline:
                warnings.append("快照查询达到时限，仅展示已核实的结果")
                break
            if len(plans) >= cfg.max_transfer_per_sync:
                break
            if hit.link_type != "115":
                warnings.append("离线链接需下载后才能核实文件")
                continue
            try:
                async with asyncio.timeout(min(6, deadline - time.monotonic())):
                    snap = await self._share_snap(http, hit.url, hit.password, expand=True)
            except TimeoutError:
                warnings.append("快照展开超时，未核实此分享")
                continue
            if not snap.available:
                warnings.append("分享快照不可用，未猜测包内文件")
                continue
            if search and (snap.share_title or snap.file_names):
                ok, reason, _ = self._match(sub, " ".join([snap.share_title, *snap.file_names[:20]]), snapshot=True, source=hit.source)
                if not ok:
                    stats[reason] = stats.get(reason, 0) + 1
                    continue
            files = [CD2File(name=f["name"], size=f.get("size", 0), full_path=f.get("path") or f["name"])
                     for f in snap.items if not f.get("is_dir")]
            if not snap.items and not snap.partial:
                files = [CD2File(name=posixpath.basename(n), full_path=n) for n in snap.file_names]
            if snap.partial or not files:
                warnings.append("分享目录未完全展开，结果仅涵盖可见文件")
            batch = dict(files=files, cloud=cloud, plans=[], conflicts=conflicts)
            await self._ingest_staging_files(None, sub, "", target, cfg, stats=stats,
                remaining_quota=cfg.max_transfer_per_sync - len(plans), preview=batch)
            for row in batch["plans"]:
                row["source"] = hit.source
                cloud[row["episode"]] = dict(path=row["path"], size=row["size"], score=row["score"])
                plans.append(row)
        used = (await budget(self.store))["used"]
        remaining = max(0, cfg.re0_daily_points_budget - used)
        for quote in quotes:
            quote["within_budget"] = (quote["points"] is not None and
                                      quote["points"] <= min(remaining, cfg.re0_max_points_per_unlock))
        eligible = [q["points"] for q in quotes if q["fee"] == "locked" and q["gap_match"] and q["within_budget"]]
        estimate = (eligible[0] if not plans and eligible and not any(e != "未配置 PanSou" for e in errors.values())
                    and not baseline_uncertain
                    and cfg.re0_unlock_mode == "auto_unlock_with_budget" else 0)
        return dict(readonly=True, counts=counts, errors=errors, matched=len(ranked), stats=stats,
                    route=target, plans=plans, conflicts=conflicts, quotes=quotes, spent=0, mode=cfg.re0_unlock_mode,
                    remaining=remaining, estimated_points=estimate, warnings=list(dict.fromkeys(warnings)))
