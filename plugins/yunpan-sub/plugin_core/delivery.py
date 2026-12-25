"""Text delivery, confidence gates and inbox confirmation."""
import re
import time
import uuid
from typing import Any, Dict, List, Optional
from .models import PublicError
from providers import safe_error
from yunpan_sources import (
    Candidate, extract_candidates_from_text, normalize_title_key, parse_raw_title,
    parse_season_episode,
)
from .models import PLUGIN_ID, DeliverBody, InboxConfirmBody


def _exact_snap_total_size(snap: Any) -> Optional[int]:
    """Return total bytes only when snapshot is complete, flat (no dirs), and every file has a positive size."""
    if not snap or not getattr(snap, "available", False) or getattr(snap, "partial", False):
        return None
    if getattr(snap, "has_more", False):
        return None
    items = getattr(snap, "items", None) or []
    if not items or len(items) >= 200:
        return None
    file_count = getattr(snap, "file_count", 0) or 0
    if file_count > len(items):
        return None
    total = 0
    for it in items:
        if not isinstance(it, dict) or it.get("is_dir"):
            return None
        raw_size = it.get("size")
        if isinstance(raw_size, bool) or raw_size is None:
            return None
        if isinstance(raw_size, int):
            sz = raw_size
        elif isinstance(raw_size, str) and raw_size.isdigit():
            sz = int(raw_size)
        else:
            return None
        if sz <= 0:
            return None
        total += sz
    return total if total > 0 else None


class DeliveryMixin:
    # ------------------------------------------------------------------
    # /deliver with 3-tier Confidence Gate & Pending Inbox (Scheme A)
    # ------------------------------------------------------------------

    async def deliver_text(self, body: DeliverBody) -> Dict[str, Any]:
        """Recognize 115 share / magnet / ed2k links from free text.

        Only auto-ingests on HIGH confidence; ambiguous (including homonym anime vs live-action),
        low-confidence, or multi-work collection packs go safely to ``pending_inbox``!
        """
        cands = extract_candidates_from_text(body.text or "", source="deliver")
        if not cands:
            return {
                "recognized": False,
                "status": "unrecognized",
                "message": "未识别到 115 分享链接、磁力(magnet)或电驴(ed2k)链接",
            }
        cand = cands[0]

        parsed = parse_raw_title(body.title or body.text or "", cand.url)
        snap_names: List[str] = []
        snap_pack = False
        cand_size: Optional[int] = None
        if cand.link_type == "ed2k":
            m_ed2k = re.match(r"^ed2k://\|file\|[^|]+\|([0-9]{1,18})\|", cand.url, re.I)
            if m_ed2k and int(m_ed2k.group(1)) > 0:
                cand_size = int(m_ed2k.group(1))

        # Pure 115 share link with no title text -> unauthenticated share/snap title recovery
        if cand.link_type == "115" and (not parsed.clean_title or len(parsed.clean_title) < 2):
            http, own_http = await self._http()
            try:
                snap = await self._share_snap(http, cand.url, cand.password)
                if snap.available:
                    snap_names = snap.file_names[:10]
                    cand_size = _exact_snap_total_size(snap)
                    # Check if share contains multiple distinct movie years -> multi-movie pack
                    movie_years = {
                        y for fn in snap.file_names
                        for y in re.findall(r"[（(\[]\s*((?:19|20)\d{2})\s*[）)\]]", fn)
                    }
                    if len(movie_years) >= 2 and not any(parse_season_episode(fn) for fn in snap.file_names[:10]):
                        snap_pack = True
                    fallback_src = snap.share_title or (snap.file_names[0] if snap.file_names else "")
                    if fallback_src:
                        parsed = parse_raw_title(fallback_src, cand.url)
            finally:
                if own_http:
                    await http.aclose()

        explicit_kind = body.media_type if body.media_type in ("movie", "tv") else parsed.kind_hint
        query_title = (body.title or "").strip() or parsed.clean_title

        async def _enqueue_pending(reason: str, confidence: str, tmdb_candidates: List[Dict[str, Any]]) -> Dict[str, Any]:
            inbox_item = {
                "id": "inb_" + uuid.uuid4().hex[:10],
                "created_at": int(time.time()),
                "raw_text": (body.text or "")[:300],
                "guessed_title": query_title or "未命名资源",
                "guessed_year": parsed.year,
                "guessed_kind": explicit_kind or "tv",
                "guessed_season": parsed.season or body.season,
                "link_type": cand.link_type,
                "source": cand.source or "",
                "size": cand_size,
                "url": cand.url,
                "password": cand.password,
                "mode": body.mode if body.mode in ("oneshot", "share_watch") else "oneshot",
                "library_id": int(body.library_id) if body.library_id and str(body.library_id).isdigit() else None,
                "confidence": confidence,
                "reason": reason,
                "snap_names": snap_names[:6],
                "candidates": [
                    {
                        "tmdb_id": c.get("tmdb_id"),
                        "title": c.get("title") or c.get("name") or "",
                        "year": c.get("year"),
                        "media_type": c.get("media_type") or "tv",
                        "is_anime": bool(c.get("is_anime")),
                        "poster_url": c.get("poster_url") or "",
                    }
                    for c in tmdb_candidates[:6]
                ],
            }
            await self.add_pending_inbox(inbox_item)
            await self._notify(
                f"{PLUGIN_ID}.pending",
                {"title": inbox_item["guessed_title"], "reason": reason},
            )
            return {
                "recognized": True,
                "status": "pending_confirmation",
                "confidence": confidence,
                "reason": reason,
                "inbox_id": inbox_item["id"],
                "candidates": inbox_item["candidates"],
                "link_type": cand.link_type,
                "url": cand.url,
                "password": cand.password,
            }

        # Gate 1: Multi-work collection pack -> NEVER auto-ingest into a single movie/show!
        if parsed.is_collection_pack or snap_pack:
            return await _enqueue_pending("检测到多部合集包，为防错分库已转入待确认收件箱", "pack", [])

        # Gate 2: Empty / unidentifiable title -> Pending Inbox
        if not query_title:
            return await _enqueue_pending("未能从文本或分享快照中提取有效片名，请手动指定作品", "low", [])

        # Search TMDB via MovieClaw's real search.titles operation (FIXED from nonexistent media.search!)
        tmdb_results: List[Dict[str, Any]] = []
        try:
            tmdb_results = await self.search_tmdb_titles(query_title, kind=explicit_kind or None)
            if not tmdb_results and parsed.aliases:
                tmdb_results = await self.search_tmdb_titles(parsed.aliases[0], kind=explicit_kind or None)
        except Exception as exc:
            self.log.warning("deliver 调用 search.titles 失败 (%s): %s", query_title, safe_error(exc))

        if not tmdb_results:
            return await _enqueue_pending(f"TMDB 未找到「{query_title}」的匹配作品，请人工确认", "low", [])

        # Gate 3: Evaluate confidence — require normalized exact title/alias match & no unresolved ambiguity
        want_keys = {normalize_title_key(query_title)} | {normalize_title_key(a) for a in parsed.aliases if a}
        exact_matches: List[Dict[str, Any]] = []
        for item in tmdb_results:
            item_keys = {normalize_title_key(item.get("title") or item.get("name") or "")}
            if item.get("original_title"):
                item_keys.add(normalize_title_key(item["original_title"]))
            for al in item.get("aliases") or []:
                item_keys.add(normalize_title_key(al))
            if want_keys & item_keys:
                exact_matches.append(item)

        if not exact_matches:
            return await _enqueue_pending(
                f"「{query_title}」无精确 TMDB 标题匹配（置信度不足），请从候选中点选确认",
                "low",
                tmdb_results,
            )

        # Narrow exact matches using explicit year / anime-vs-live signal / media_type
        narrowed = list(exact_matches)
        if explicit_kind in ("movie", "tv"):
            by_kind = [c for c in narrowed if c.get("media_type") == explicit_kind]
            if by_kind:
                narrowed = by_kind
        if parsed.year:
            by_year = [c for c in narrowed if c.get("year") and abs(int(c["year"]) - int(parsed.year)) <= 1]
            if by_year:
                narrowed = by_year
        if parsed.anime_signal == "anime":
            by_sig = [c for c in narrowed if c.get("is_anime")]
            if by_sig:
                narrowed = by_sig
        elif parsed.anime_signal == "live_action":
            by_sig = [c for c in narrowed if not c.get("is_anime")]
            if by_sig:
                narrowed = by_sig

        # Homonym conflict check: if multiple candidates remain (e.g. 雪中悍刀行 anime + live-action) -> Ambiguous!
        if len(narrowed) > 1:
            has_anime_mix = len({bool(c.get("is_anime")) for c in narrowed}) > 1
            reason = (
                f"「{query_title}」同时命中动漫与真人剧候选，请手动确认目标作品"
                if has_anime_mix
                else f"「{query_title}」命中 {len(narrowed)} 部同名作品，请手动确认年份与版本"
            )
            return await _enqueue_pending(reason, "ambiguous", narrowed)

        # Check year conflict on the sole winner
        winner = narrowed[0]
        if parsed.year and winner.get("year") and abs(int(winner["year"]) - int(parsed.year)) > 2:
            return await _enqueue_pending(
                f"文本年份 ({parsed.year}) 与唯一候选《{winner.get('title')}》({winner.get('year')}) 不一致，请确认",
                "ambiguous",
                tmdb_results,
            )

        # HIGH confidence! Auto-route & ingest immediately
        return await self._create_and_run_delivered_sub(
            title=str(winner.get("title") or winner.get("name") or query_title),
            kind=str(winner.get("media_type") or explicit_kind or "movie"),
            year=winner.get("year"),
            tmdb_id=winner.get("tmdb_id"),
            poster_url=str(winner.get("poster_url") or ""),
            is_anime=bool(winner.get("is_anime")),
            has_homonym_conflict=bool(winner.get("has_homonym_conflict")),
            library_id=(int(body.library_id) if body.library_id and str(body.library_id).isdigit() else None),
            season=parsed.season or body.season,
            mode=body.mode if body.mode in ("oneshot", "share_watch") else "oneshot",
            cand=cand,
            allow_multi_season=False,
        )

    async def _create_and_run_delivered_sub(
        self,
        *,
        title: str,
        kind: str,
        year: Optional[int],
        tmdb_id: Optional[int],
        poster_url: str,
        is_anime: bool,
        has_homonym_conflict: bool,
        library_id: Optional[int],
        season: int,
        mode: str,
        cand: Candidate,
        allow_multi_season: bool = False,
        best_version: Optional[bool] = None,
    ) -> Dict[str, Any]:
        settings = await self.get_settings()
        effective_best_version = settings.default_best_version if best_version is None else bool(best_version)
        auto_lib = library_id is None
        resolved_lib_id = library_id
        route_matched: Optional[bool] = None
        route_reason = ""
        if auto_lib:
            rinfo = await self.resolve_auto_library(title, kind, year=year, tmdb_id=tmdb_id)
            resolved_lib_id = rinfo.get("library_id")
            route_matched = rinfo.get("route_matched")
            route_reason = rinfo.get("route_reason") or ""

        sub = {
            "id": "sub_" + uuid.uuid4().hex[:10],
            "title": title,
            "kind": kind,
            "year": year,
            "tmdb_id": tmdb_id,
            "poster_url": poster_url,
            "library_id": resolved_lib_id,
            "auto_library": auto_lib,
            "route_matched": route_matched,
            "route_reason": route_reason,
            "season": season,
            "total_episodes": None,
            "mode": mode,
            "share_url": cand.url,
            "share_password": cand.password,
            "keywords": [title],
            "channels": [],
            "is_anime": is_anime,
            "has_homonym_conflict": has_homonym_conflict,
            "include_keywords": [],
            "exclude_keywords": [],
            "allow_multi_season": allow_multi_season,
            "best_version": effective_best_version,
            "filter_specials": settings.filter_specials,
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
        await self.save_sub(sub)
        try:
            run_res = await self.process_subscription(sub["id"])
        except Exception:
            if mode == "oneshot":
                latest = await self.get_sub(sub["id"])
                if latest and not latest.get("landed_files") and not latest.get("pending_offline"):
                    await self.delete_sub(sub["id"])
            raise
        return {
            "recognized": True,
            "status": "ingested",
            "confidence": "high",
            "link_type": cand.link_type,
            "url": cand.url,
            "password": cand.password,
            "title": title,
            "media_type": kind,
            "tmdb_id": tmdb_id,
            "is_anime": is_anime,
            "library_id": sub.get("library_id"),
            "route_matched": route_matched,
            "route_reason": route_reason,
            "sub_id": sub["id"],
            "result": run_res,
        }

    async def confirm_pending_inbox(self, item_id: str, body: InboxConfirmBody) -> Dict[str, Any]:
        async with self.auth_lock:
            settings = await self.get_settings()
            if body.expected_best_version is not None and bool(body.expected_best_version) != bool(settings.default_best_version):
                raise PublicError(409, "全局洗版策略已变更，请刷新页面核对后重新确认")
            if body.library_id is not None:
                try:
                    libraries = await self._list_mc_libraries()
                except Exception:
                    libraries = []
                if not any(str(lib.get("id")) == str(body.library_id) for lib in libraries):
                    raise PublicError(409, "当前所选目标库暂不可用，请刷新媒体库列表或改选可用库后再确认")
            entry = await self.remove_pending_inbox(item_id, for_transfer=True)
            if not entry:
                raise PublicError(404, "待确认条目不存在或已处理")
            effective_best_version = settings.default_best_version
        cand = Candidate(
            link_type=entry.get("link_type", "115"),
            url=entry.get("url", ""),
            password=entry.get("password", ""),
            title=entry.get("guessed_title", ""),
            source="inbox",
        )
        result = await self._create_and_run_delivered_sub(
            title=body.title.strip(),
            kind=body.kind,
            year=body.year,
            tmdb_id=body.tmdb_id,
            poster_url=body.poster_url.strip(),
            is_anime=body.is_anime,
            has_homonym_conflict=False,
            library_id=body.library_id,
            season=body.season,
            mode=body.mode,
            cand=cand,
            allow_multi_season=body.allow_multi_season,
            best_version=effective_best_version,
        )
        if (result.get('result') or {}).get('landed'):
            self._notify_strm_archived('inbox')
        return result
